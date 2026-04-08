package usage

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
)

type postgresUsageRepository struct {
	db *pgxpool.Pool
}

// NewPostgresRepository returns a UsageRepository backed by PostgreSQL.
func NewPostgresRepository(db *pgxpool.Pool) UsageRepository {
	return &postgresUsageRepository{db: db}
}

func (r *postgresUsageRepository) GetSummary(ctx context.Context, customerID, metricKey string, periodStart time.Time) (decimal.Decimal, int64, time.Time, error) {
	var aggValue decimal.Decimal
	var eventCount int64
	var updatedAt time.Time
	err := r.db.QueryRow(ctx,
		`SELECT agg_value, event_count, updated_at FROM usage_aggregates
		 WHERE customer_id = $1 AND metric_key = $2 AND period_start = $3`,
		customerID, metricKey, periodStart,
	).Scan(&aggValue, &eventCount, &updatedAt)
	return aggValue, eventCount, updatedAt, err
}

func (r *postgresUsageRepository) GetMetricAggregationType(ctx context.Context, metricKey string) (string, error) {
	var aggType string
	err := r.db.QueryRow(ctx,
		`SELECT aggregation_type FROM metrics WHERE key = $1`, metricKey).Scan(&aggType)
	return aggType, err
}

func (r *postgresUsageRepository) CountLateEvents(ctx context.Context, customerID, metricKey string, periodStart, periodEnd time.Time) (int64, error) {
	var count int64
	err := r.db.QueryRow(ctx,
		`SELECT COUNT(*) FROM events
		 WHERE customer_id = $1 AND metric_key = $2
		 AND timestamp >= $3 AND timestamp < $4 AND received_at > $4`,
		customerID, metricKey, periodStart, periodEnd,
	).Scan(&count)
	return count, err
}