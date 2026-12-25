// Package budgets holds per-customer usage budgets, the alerts that fire when
// usage crosses a threshold, and an end-of-month forecast.
//
// A budget limits one metric for one customer per calendar month (UTC). It is
// in usage units, not money. Alerts fire once per threshold per month.
package budgets

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/abaxus/abaxus-api/internal/webhooks"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
	"github.com/shopspring/decimal"
)

// DefaultThresholds are the alert percentages used when none are given.
var DefaultThresholds = []int{50, 80, 100}

// AlertEvent is the webhook event type sent when a threshold is crossed.
const AlertEvent = "budget.threshold_crossed"

// ErrNotFound means no such budget.
var ErrNotFound = errors.New("budget not found")

// Budget is a usage limit.
type Budget struct {
	ID         string          `json:"id"`
	CustomerID string          `json:"customer_id"`
	MetricKey  string          `json:"metric_key"`
	Limit      decimal.Decimal `json:"limit"`
	Thresholds []int           `json:"thresholds"`
	HardCap    bool            `json:"hard_cap"`
	CreatedAt  time.Time       `json:"created_at"`
}

// Input creates or replaces the budget for a customer and metric.
type Input struct {
	CustomerID string
	MetricKey  string
	Limit      decimal.Decimal
	Thresholds []int
	HardCap    bool
}

// State summarises where usage stands against the limit.
type State string

const (
	StateOK       State = "ok"
	StateWarning  State = "warning"  // a threshold below 100 was crossed
	StateExceeded State = "exceeded" // at or past the limit
)

// Status is a budget with this month's usage.
type Status struct {
	Budget
	PeriodStart time.Time       `json:"period_start"`
	PeriodEnd   time.Time       `json:"period_end"`
	Usage       decimal.Decimal `json:"usage"`
	Percent     float64         `json:"percent"`
	State       State           `json:"state"`
}

// Forecast projects usage to the end of the month by extending the pace so far.
type Forecast struct {
	CustomerID      string          `json:"customer_id"`
	MetricKey       string          `json:"metric_key"`
	PeriodStart     time.Time       `json:"period_start"`
	PeriodEnd       time.Time       `json:"period_end"`
	UsageToDate     decimal.Decimal `json:"usage_to_date"`
	ElapsedFraction float64         `json:"elapsed_fraction"`
	Projected       decimal.Decimal `json:"projected"`
	Method          string          `json:"method"`
	// Confidence is "low" in the first tenth of the month, when one busy day
	// moves the projection a lot.
	Confidence string `json:"confidence"`
	// Limit and ProjectedPercent are set when a budget exists.
	Limit            *decimal.Decimal `json:"limit,omitempty"`
	ProjectedPercent *float64         `json:"projected_percent,omitempty"`
}

// Service reads and writes budgets.
type Service struct {
	db  *pgxpool.Pool
	wh  *webhooks.Writer
	log zerolog.Logger
	now func() time.Time
}

// NewService creates a Service. wh may be nil: alerts are then recorded but not sent.
func NewService(db *pgxpool.Pool, wh *webhooks.Writer, log zerolog.Logger) *Service {
	return &Service{db: db, wh: wh, log: log, now: func() time.Time { return time.Now().UTC() }}
}

func project(ctx context.Context) string {
	if p := middleware.ProjectIDFromContext(ctx); p != "" {
		return p
	}
	return "proj_default"
}

func monthOf(t time.Time) (start, end time.Time) {
	start = time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
	return start, start.AddDate(0, 1, 0)
}

// ValidateThresholds checks percentages are 1 to 1000 and returns them sorted and unique.
func ValidateThresholds(in []int) ([]int, error) {
	if len(in) == 0 {
		return append([]int(nil), DefaultThresholds...), nil
	}
	seen := map[int]bool{}
	var out []int
	for _, t := range in {
		if t < 1 || t > 1000 {
			return nil, fmt.Errorf("thresholds must be percentages between 1 and 1000, got %d", t)
		}
		if !seen[t] {
			seen[t] = true
			out = append(out, t)
		}
	}
	sort.Ints(out)
	return out, nil
}

// Upsert creates the budget for a customer and metric, or replaces its limit
// and settings. Thresholds already alerted this month stay alerted.
func (s *Service) Upsert(ctx context.Context, in Input) (Budget, error) {
	var b Budget
	th, err := ValidateThresholds(in.Thresholds)
	if err != nil {
		return b, err
	}
	err = s.db.QueryRow(ctx, `
		INSERT INTO budgets (id, project_id, customer_id, metric_key, limit_value, thresholds, hard_cap)
		VALUES ($1,$2,$3,$4,$5,$6,$7)
		ON CONFLICT (project_id, customer_id, metric_key)
		DO UPDATE SET limit_value = EXCLUDED.limit_value, thresholds = EXCLUDED.thresholds, hard_cap = EXCLUDED.hard_cap
		RETURNING id, customer_id, metric_key, limit_value, thresholds, hard_cap, created_at`,
		"bud_"+idgen.NewULID(), project(ctx), in.CustomerID, in.MetricKey, in.Limit, th, in.HardCap).
		Scan(&b.ID, &b.CustomerID, &b.MetricKey, &b.Limit, &b.Thresholds, &b.HardCap, &b.CreatedAt)
	return b, err
}

// Delete removes a budget and its alert history.
func (s *Service) Delete(ctx context.Context, id string) error {
	tag, err := s.db.Exec(ctx, `DELETE FROM budgets WHERE id = $1 AND project_id = $2`, id, project(ctx))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func classify(usage, limit decimal.Decimal, thresholds []int) (float64, State) {
	pct, _ := usage.Div(limit).Mul(decimal.NewFromInt(100)).Float64()
	switch {
	case pct >= 100:
		return pct, StateExceeded
	case len(thresholds) > 0 && pct >= float64(thresholds[0]):
		return pct, StateWarning
	}
	return pct, StateOK
}

const statusSQL = `
	SELECT b.id, b.customer_id, b.metric_key, b.limit_value, b.thresholds, b.hard_cap, b.created_at,
	       COALESCE(ua.agg_value, 0)
	  FROM budgets b
	  LEFT JOIN usage_aggregates ua
	    ON ua.project_id = b.project_id AND ua.customer_id = b.customer_id
	   AND ua.metric_key = b.metric_key AND ua.period_start = $2
	 WHERE b.project_id = $1`

func (s *Service) scanStatuses(ctx context.Context, q string, args ...any) ([]Status, error) {
	start, end := monthOf(s.now())
	rows, err := s.db.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Status{}
	for rows.Next() {
		st := Status{PeriodStart: start, PeriodEnd: end}
		if err := rows.Scan(&st.ID, &st.CustomerID, &st.MetricKey, &st.Limit, &st.Thresholds, &st.HardCap, &st.CreatedAt, &st.Usage); err != nil {
			return nil, err
		}
		st.Percent, st.State = classify(st.Usage, st.Limit, st.Thresholds)
		out = append(out, st)
	}
	return out, rows.Err()
}

// List returns every budget of the project with this month's usage.
func (s *Service) List(ctx context.Context, customerID string) ([]Status, error) {
	start, _ := monthOf(s.now())
	q, args := statusSQL, []any{project(ctx), start}
	if customerID != "" {
		q += ` AND b.customer_id = $3`
		args = append(args, customerID)
	}
	return s.scanStatuses(ctx, q+` ORDER BY b.customer_id, b.metric_key`, args...)
}

// For returns the budget of a customer and metric, or nil when there is none.
func (s *Service) For(ctx context.Context, customerID, metricKey string) (*Status, error) {
	start, _ := monthOf(s.now())
	rows, err := s.scanStatuses(ctx, statusSQL+` AND b.customer_id = $3 AND b.metric_key = $4`, project(ctx), start, customerID, metricKey)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return &rows[0], nil
}

// forecastInputs reads, in one statement, what a forecast needs: the
// metric's aggregation type, this month's aggregate and the budget limit (nil
// when the customer has no budget for the metric).
func (s *Service) forecastInputs(ctx context.Context, customerID, metricKey string, start time.Time) (usage decimal.Decimal, agg string, limit *decimal.Decimal, err error) {
	err = s.db.QueryRow(ctx, `
		SELECT m.aggregation_type,
		       COALESCE((SELECT sum(agg_value) FROM usage_aggregates
		                  WHERE project_id = $2 AND customer_id = $3 AND metric_key = $1 AND period_start = $4), 0),
		       (SELECT limit_value FROM budgets
		         WHERE project_id = $2 AND customer_id = $3 AND metric_key = $1)
		  FROM metrics m
		 WHERE m.key = $1 AND m.project_id = $2`,
		metricKey, project(ctx), customerID, start).Scan(&agg, &usage, &limit)
	if errors.Is(err, pgx.ErrNoRows) {
		return decimal.Zero, "", nil, fmt.Errorf("metric %q does not exist", metricKey)
	}
	return usage, agg, limit, err
}

// ErrNotForecastable means the metric's aggregation has no meaningful linear projection.
var ErrNotForecastable = errors.New("forecast supports metrics that sum or count")

// Forecast extends this month's pace to month end. It is linear: usage so far
// divided by the share of the month that has passed.
func (s *Service) Forecast(ctx context.Context, customerID, metricKey string) (Forecast, error) {
	now := s.now()
	start, end := monthOf(now)
	f := Forecast{CustomerID: customerID, MetricKey: metricKey, PeriodStart: start, PeriodEnd: end, Method: "linear"}

	usage, agg, limit, err := s.forecastInputs(ctx, customerID, metricKey, start)
	if err != nil {
		return f, err
	}
	switch agg {
	case "sum", "count":
		f.Method = "linear"
	case "max", "min", "last", "unique_count", "percentile":
		// These do not simply grow with time: the value so far is held.
		f.Method = "hold"
	default:
		return f, ErrNotForecastable
	}
	f.UsageToDate = usage
	f.ElapsedFraction = now.Sub(start).Seconds() / end.Sub(start).Seconds()
	f.Confidence = "high"
	if f.ElapsedFraction < 0.1 {
		f.Confidence = "low"
	}
	frac := f.ElapsedFraction
	if frac < 0.01 {
		frac = 0.01 // avoid dividing by a few minutes at the start of the month
	}
	f.Projected = usage.Div(decimal.NewFromFloat(frac)).Round(6)
	if f.Method == "hold" {
		f.Projected = usage
	}

	if limit != nil {
		pct, _ := f.Projected.Div(*limit).Mul(decimal.NewFromInt(100)).Float64()
		f.Limit, f.ProjectedPercent = limit, &pct
	}
	return f, nil
}

// Evaluate fires an alert for every budget threshold crossed this month that
// has not alerted yet, across all projects. It returns how many it fired.
// Safe to run from several replicas: the alert row is claimed before sending.
//
// The selection returns only thresholds that are crossed and have no alert
// row for the month, so a run where nothing new is due writes nothing: a
// budget that alerted at 50 percent on the first day is not re-claimed every
// 30 seconds for the rest of the month. The crossing test is exact
// (usage * 100 >= limit * threshold, in decimal). Each alert is still claimed
// and sent one at a time, so a crash or a failed send leaves at most that one
// alert to the next run.
func (s *Service) Evaluate(ctx context.Context) (int, error) {
	start, _ := monthOf(s.now())
	rows, err := s.db.Query(ctx, `
		SELECT b.id, b.project_id, b.customer_id, b.metric_key, b.limit_value, ua.agg_value, t.threshold
		  FROM budgets b
		  JOIN usage_aggregates ua
		    ON ua.project_id = b.project_id AND ua.customer_id = b.customer_id
		   AND ua.metric_key = b.metric_key AND ua.period_start = $1
		 CROSS JOIN LATERAL unnest(b.thresholds) WITH ORDINALITY AS t(threshold, ord)
		 WHERE ua.agg_value * 100 >= b.limit_value * t.threshold
		   AND NOT EXISTS (
		       SELECT 1 FROM budget_alerts a
		        WHERE a.budget_id = b.id AND a.period_start = $1 AND a.threshold = t.threshold)
		 ORDER BY b.id, t.ord`, start)
	if err != nil {
		return 0, err
	}
	type due struct {
		id, project, customer, metric string
		limit, usage                  decimal.Decimal
		threshold                     int
	}
	var all []due
	for rows.Next() {
		var d due
		if err := rows.Scan(&d.id, &d.project, &d.customer, &d.metric, &d.limit, &d.usage, &d.threshold); err != nil {
			rows.Close()
			return 0, err
		}
		all = append(all, d)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	fired := 0
	for _, d := range all {
		pct, _ := d.usage.Div(d.limit).Mul(decimal.NewFromInt(100)).Float64()
		tag, err := s.db.Exec(ctx, `
			INSERT INTO budget_alerts (budget_id, period_start, threshold, usage_value)
			VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`, d.id, start, d.threshold, d.usage)
		if err != nil {
			return fired, err
		}
		if tag.RowsAffected() == 0 {
			continue // another replica claimed it since the selection
		}
		payload := map[string]any{
			"budget_id": d.id, "customer_id": d.customer, "metric_key": d.metric,
			"threshold": d.threshold, "usage": d.usage.String(), "limit": d.limit.String(),
			"percent": pct, "period_start": start,
		}
		if err := s.wh.Publish(ctx, d.project, AlertEvent, payload); err != nil {
			// Release the claim so the next run retries.
			_, _ = s.db.Exec(ctx, `DELETE FROM budget_alerts WHERE budget_id=$1 AND period_start=$2 AND threshold=$3`, d.id, start, d.threshold)
			return fired, err
		}
		fired++
	}
	return fired, nil
}

// Run evaluates budgets every interval until ctx ends.
func (s *Service) Run(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if n, err := s.Evaluate(ctx); err != nil {
				s.log.Error().Err(err).Msg("evaluate budgets")
			} else if n > 0 {
				s.log.Info().Int("alerts", n).Msg("budget alerts fired")
			}
		}
	}
}
