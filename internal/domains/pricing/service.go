package pricing

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/abaxus/abaxus-api/internal/projectctx"
	"time"

	"github.com/abaxus/abaxus-api/internal/aggregation"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
)

// Compute runs a billing calculation for the given request, stores the result,
// and returns it. If the idempotency key already exists the stored result is
// returned directly. This is the shared calculation logic used by both the
// HTTP handler and the auto-invoicing worker.
func Compute(ctx context.Context, db *pgxpool.Pool, req domain.CalculateRequest) (*domain.CalculationResult, error) {
	// Return cached result on idempotency hit.
	if req.IdempotencyKey != "" {
		var existingResult json.RawMessage
		err := db.QueryRow(ctx,
			`SELECT result FROM calculations WHERE idempotency_key = $1`, req.IdempotencyKey,
		).Scan(&existingResult)
		if err == nil {
			var result domain.CalculationResult
			if jsonErr := json.Unmarshal(existingResult, &result); jsonErr == nil {
				return &result, nil
			}
		}
	}

	periodStart, err := time.Parse(time.RFC3339, req.PeriodStart)
	if err != nil {
		return nil, errors.New("period_start must be ISO8601")
	}
	periodEnd, err := time.Parse(time.RFC3339, req.PeriodEnd)
	if err != nil {
		return nil, errors.New("period_end must be ISO8601")
	}

	// Load subscription.
	var sub domain.Subscription
	err = db.QueryRow(ctx,
		`SELECT id, customer_id, plan_id, plan_version, start_date, end_date, overrides, billing_anchor, status
		 FROM subscriptions WHERE id = $1 AND ($2 = '' OR project_id = $2)`,
		req.SubscriptionID, projectctx.From(ctx),
	).Scan(&sub.ID, &sub.CustomerID, &sub.PlanID, &sub.PlanVersion, &sub.StartDate, &sub.EndDate,
		&sub.Overrides, &sub.BillingAnchor, &sub.Status)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, errors.New("subscription not found")
	}
	if err != nil {
		return nil, errors.New("failed to load subscription")
	}
	if req.CustomerID == "" {
		req.CustomerID = sub.CustomerID
	}

	// Load plan definition.
	var planDef json.RawMessage
	var planCurrency string
	err = db.QueryRow(ctx,
		`SELECT definition, currency FROM price_plans WHERE id = $1 AND version = $2 AND ($3 = '' OR project_id = $3)`,
		sub.PlanID, sub.PlanVersion, projectctx.From(ctx),
	).Scan(&planDef, &planCurrency)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, errors.New("plan version not found")
	}
	if err != nil {
		return nil, errors.New("failed to load plan")
	}

	var plan domain.PricePlan
	if err := json.Unmarshal(planDef, &plan); err != nil {
		return nil, errors.New("invalid plan definition")
	}

	// Apply subscription overrides.
	overrides := make(map[string]json.RawMessage)
	if len(sub.Overrides) > 0 {
		_ = json.Unmarshal(sub.Overrides, &overrides)
	}

	var lineItems []domain.LineItem
	totalAmount := decimal.Zero

	for _, charge := range plan.Charges {
		if override, ok := overrides[charge.Key]; ok {
			charge.Properties = override
		}

		var usageVal decimal.Decimal
		if charge.Model != "flat_fee" {
			var aggType string
			_ = db.QueryRow(ctx,
				`SELECT aggregation_type FROM metrics WHERE key = $1 AND ($2 = '' OR project_id = $2)`, charge.MetricKey, projectctx.From(ctx),
			).Scan(&aggType)
			if aggType == "" {
				aggType = string(aggregation.Sum)
			}

			r, err := aggregation.ParseSQL(aggType, db).Aggregate(ctx, aggregation.AggregateParams{
				ProjectID:      projectctx.From(ctx),
				CustomerID:     sub.CustomerID,
				SubscriptionID: sub.ID,
				MetricKey:      charge.MetricKey,
				PeriodStart:    periodStart,
				PeriodEnd:      periodEnd,
			})
			if err == nil {
				usageVal = r.Value
			}
		}

		li, err := calculateCharge(charge, usageVal)
		if err != nil {
			return nil, err
		}
		lineItems = append(lineItems, li)
		totalAmount = totalAmount.Add(li.Amount)
	}

	calcID := idgen.NewULID()
	now := time.Now().UTC()

	result := &domain.CalculationResult{
		CalculationID:  calcID,
		CustomerID:     sub.CustomerID,
		SubscriptionID: sub.ID,
		PeriodStart:    periodStart,
		PeriodEnd:      periodEnd,
		Currency:       planCurrency,
		TotalAmount:    totalAmount,
		LineItems:      lineItems,
		ComputedAt:     now,
	}

	checksumData, _ := json.Marshal(result)
	result.Checksum = idgen.SHA256Hex(checksumData)

	resultJSON, _ := json.Marshal(result)
	_, _ = db.Exec(ctx,
		`INSERT INTO calculations (id, customer_id, subscription_id, period_start, period_end, result, checksum, computed_at, idempotency_key)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		 ON CONFLICT (idempotency_key) DO NOTHING`,
		calcID, sub.CustomerID, sub.ID, periodStart, periodEnd, resultJSON, result.Checksum, now, req.IdempotencyKey,
	)

	return result, nil
}
