package usage

import (
	"context"
	"time"

	"github.com/shopspring/decimal"
)

// UsageRepository defines data access for the usage domain.
type UsageRepository interface {
	// GetSummary returns the pre-aggregated value, event count, and updated_at
	// from usage_aggregates. Returns (zero, 0, zero, pgx.ErrNoRows) when absent.
	GetSummary(ctx context.Context, customerID, metricKey string, periodStart time.Time) (decimal.Decimal, int64, time.Time, error)
	// GetMetricAggregationType returns the aggregation_type for a metric.
	// Returns pgx.ErrNoRows when the metric is not found.
	GetMetricAggregationType(ctx context.Context, metricKey string) (string, error)
	// CountLateEvents counts events that arrived after periodEnd but have a
	// timestamp within the period (late-arriving events).
	CountLateEvents(ctx context.Context, customerID, metricKey string, periodStart, periodEnd time.Time) (int64, error)
	// ListAggregatesInRange returns materialised usage_aggregates rows whose
	// period_start falls in [periodStart, periodEnd), each joined with its
	// metric's aggregation_type. customerID/metricKey are optional filters
	// (empty string means no filter). Backs POST /v1/usage/verify (ADR-009).
	ListAggregatesInRange(ctx context.Context, customerID, metricKey string, periodStart, periodEnd time.Time) ([]AggregateRow, error)
}

// AggregateRow is one usage_aggregates row plus its metric's aggregation_type.
type AggregateRow struct {
	ProjectID       string
	CustomerID      string
	MetricKey       string
	PeriodStart     time.Time
	PeriodEnd       time.Time
	AggValue        decimal.Decimal
	EventCount      int64
	AggregationType string
}
