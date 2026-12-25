package usage

import (
	"context"
	"fmt"
	"time"

	"github.com/abaxus/abaxus-api/internal/middleware"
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
	q := `SELECT agg_value, event_count, updated_at FROM usage_aggregates
		 WHERE customer_id = $1 AND metric_key = $2 AND period_start = $3`
	args := []any{customerID, metricKey, periodStart}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		q += ` AND project_id = $4`
		args = append(args, pid)
	}
	err := r.db.QueryRow(ctx, q, args...).Scan(&aggValue, &eventCount, &updatedAt)
	return aggValue, eventCount, updatedAt, err
}

func (r *postgresUsageRepository) GetMetricAggregationType(ctx context.Context, metricKey string) (string, error) {
	q := `SELECT aggregation_type FROM metrics WHERE key = $1`
	args := []any{metricKey}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		q += ` AND project_id = $2`
		args = append(args, pid)
	}
	var aggType string
	err := r.db.QueryRow(ctx, q, args...).Scan(&aggType)
	return aggType, err
}

func (r *postgresUsageRepository) ListAggregatesInRange(ctx context.Context, customerID, metricKey string, periodStart, periodEnd time.Time) ([]AggregateRow, error) {
	q := `SELECT ua.project_id, ua.customer_id, ua.metric_key, ua.period_start, ua.period_end, ua.agg_value, ua.event_count, m.aggregation_type
		 FROM usage_aggregates ua
		 JOIN metrics m ON m.key = ua.metric_key AND m.project_id = ua.project_id
		 WHERE ua.period_start >= $1 AND ua.period_start < $2`
	args := []any{periodStart, periodEnd}
	idx := 3
	if customerID != "" {
		q += fmt.Sprintf(` AND ua.customer_id = $%d`, idx)
		args = append(args, customerID)
		idx++
	}
	if metricKey != "" {
		q += fmt.Sprintf(` AND ua.metric_key = $%d`, idx)
		args = append(args, metricKey)
		idx++
	}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		q += fmt.Sprintf(` AND ua.project_id = $%d`, idx)
		args = append(args, pid)
	}
	q += ` ORDER BY ua.customer_id, ua.metric_key, ua.period_start`

	rows, err := r.db.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []AggregateRow
	for rows.Next() {
		var a AggregateRow
		if err := rows.Scan(&a.ProjectID, &a.CustomerID, &a.MetricKey, &a.PeriodStart, &a.PeriodEnd,
			&a.AggValue, &a.EventCount, &a.AggregationType); err != nil {
			continue
		}
		items = append(items, a)
	}
	return items, rows.Err()
}

func (r *postgresUsageRepository) CountLateEvents(ctx context.Context, customerID, metricKey string, periodStart, periodEnd time.Time) (int64, error) {
	q := `SELECT COUNT(*) FROM events
		 WHERE subject = $1 AND type = $2
		 AND event_time >= $3 AND event_time < $4 AND received_at > $4`
	args := []any{customerID, metricKey, periodStart, periodEnd}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		q += ` AND project_id = $5`
		args = append(args, pid)
	}
	var count int64
	err := r.db.QueryRow(ctx, q, args...).Scan(&count)
	return count, err
}
