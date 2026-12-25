package pricing

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/abaxus/abaxus-api/internal/projectctx"
	"time"

	"github.com/abaxus/abaxus-api/internal/aggregation"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
)

// ErrSubscriptionNotFound means no such subscription in the project.
var ErrSubscriptionNotFound = errors.New("subscription not found")

// ForecastLine is one charge of the plan, now and at month end.
type ForecastLine struct {
	ChargeKey       string          `json:"charge_key"`
	MetricKey       string          `json:"metric_key"`
	Model           string          `json:"model"`
	UsageToDate     decimal.Decimal `json:"usage_to_date"`
	ProjectedUsage  decimal.Decimal `json:"projected_usage"`
	AmountToDate    decimal.Decimal `json:"amount_to_date"`
	ProjectedAmount decimal.Decimal `json:"projected_amount"`
	// Method says how usage was projected: "linear" for sum and count,
	// "hold" for the others (the value so far is assumed to stay).
	Method string `json:"method"`
}

// SpendForecast is what a subscription is on course to cost this month.
type SpendForecast struct {
	SubscriptionID  string          `json:"subscription_id"`
	CustomerID      string          `json:"customer_id"`
	Currency        string          `json:"currency"`
	PeriodStart     time.Time       `json:"period_start"`
	PeriodEnd       time.Time       `json:"period_end"`
	ElapsedFraction float64         `json:"elapsed_fraction"`
	Confidence      string          `json:"confidence"`
	SpendToDate     decimal.Decimal `json:"spend_to_date"`
	ProjectedSpend  decimal.Decimal `json:"projected_spend"`
	Lines           []ForecastLine  `json:"lines"`
	Notes           []string        `json:"notes"`
}

// project extends usage so far to the end of the period.
//
// Sum and count grow with time, so they are extended at the pace so far.
// Maximum, minimum, last, unique count and percentile do not simply grow, so
// the value so far is held: the projection is then "if nothing more happens".
func project(aggType string, usage decimal.Decimal, elapsed float64) (decimal.Decimal, string) {
	switch aggType {
	case "sum", "count":
		if elapsed < 0.01 {
			elapsed = 0.01
		}
		return usage.Div(decimal.NewFromFloat(elapsed)).Round(6), "linear"
	}
	return usage, "hold"
}

// ForecastSpend prices this month's projected usage with the subscription's own
// plan version and overrides, through the same charge calculation invoices use.
// The month is the UTC calendar month; the subscription's billing anchor is not
// applied. Taxes, discounts and prepaid credit are not part of it.
func ForecastSpend(ctx context.Context, db *pgxpool.Pool, subscriptionID string, now time.Time) (*SpendForecast, error) {
	q := `SELECT id, customer_id, plan_id, plan_version, overrides FROM subscriptions WHERE id = $1`
	args := []any{subscriptionID}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		q += ` AND project_id = $2`
		args = append(args, pid)
	}
	var sub domain.Subscription
	if err := db.QueryRow(ctx, q, args...).Scan(&sub.ID, &sub.CustomerID, &sub.PlanID, &sub.PlanVersion, &sub.Overrides); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrSubscriptionNotFound
		}
		return nil, err
	}
	var def json.RawMessage
	var currency string
	if err := db.QueryRow(ctx, `SELECT definition, currency FROM price_plans WHERE id = $1 AND version = $2 AND ($3 = '' OR project_id = $3)`,
		sub.PlanID, sub.PlanVersion, projectctx.From(ctx)).Scan(&def, &currency); err != nil {
		return nil, fmt.Errorf("load plan: %w", err)
	}
	var plan domain.PricePlan
	if err := json.Unmarshal(def, &plan); err != nil {
		return nil, fmt.Errorf("plan definition: %w", err)
	}
	overrides := map[string]json.RawMessage{}
	if len(sub.Overrides) > 0 {
		_ = json.Unmarshal(sub.Overrides, &overrides)
	}

	start := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	end := start.AddDate(0, 1, 0)
	f := &SpendForecast{
		SubscriptionID: sub.ID, CustomerID: sub.CustomerID, Currency: currency, PeriodStart: start, PeriodEnd: end,
		ElapsedFraction: now.Sub(start).Seconds() / end.Sub(start).Seconds(), Confidence: "high", Lines: []ForecastLine{},
		Notes: []string{"Usage is priced with the plan version this subscription pins. VAT, discounts and prepaid credit are not included."},
	}
	if f.ElapsedFraction < 0.1 {
		f.Confidence = "low"
	}

	for _, charge := range plan.Charges {
		if o, ok := overrides[charge.Key]; ok {
			charge.Properties = o
		}
		line := ForecastLine{ChargeKey: charge.Key, MetricKey: charge.MetricKey, Model: charge.Model, Method: "none"}
		usage, projected := decimal.Zero, decimal.Zero
		if charge.Model != "flat_fee" {
			var aggType string
			_ = db.QueryRow(ctx, `SELECT aggregation_type FROM metrics WHERE key = $1 AND ($2 = '' OR project_id = $2)`, charge.MetricKey, projectctx.From(ctx)).Scan(&aggType)
			if aggType == "" {
				aggType = string(aggregation.Sum)
			}
			r, err := aggregation.ParseSQL(aggType, db).Aggregate(ctx, aggregation.AggregateParams{
				ProjectID: projectctx.From(ctx), CustomerID: sub.CustomerID, SubscriptionID: sub.ID,
				MetricKey: charge.MetricKey, PeriodStart: start, PeriodEnd: end,
			})
			if err != nil {
				return nil, fmt.Errorf("usage of %s: %w", charge.MetricKey, err)
			}
			usage = r.Value
			projected, line.Method = project(aggType, usage, f.ElapsedFraction)
			if line.Method == "hold" {
				f.Notes = append(f.Notes, fmt.Sprintf("%s is a %s metric: its value so far is assumed to stay.", charge.MetricKey, aggType))
			}
		}
		now1, err := calculateCharge(charge, usage)
		if err != nil {
			return nil, err
		}
		end1, err := calculateCharge(charge, projected)
		if err != nil {
			return nil, err
		}
		line.UsageToDate, line.ProjectedUsage = usage, projected
		line.AmountToDate, line.ProjectedAmount = now1.Amount.Round(2), end1.Amount.Round(2)
		f.SpendToDate = f.SpendToDate.Add(line.AmountToDate)
		f.ProjectedSpend = f.ProjectedSpend.Add(line.ProjectedAmount)
		f.Lines = append(f.Lines, line)
	}
	return f, nil
}
