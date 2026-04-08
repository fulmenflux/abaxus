package events

import (
	"context"
	"fmt"
	"time"

	"github.com/abaxus/abaxus-api/internal/aggregation"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type postgresEventRepository struct {
	db *pgxpool.Pool
}

// NewPostgresRepository returns an EventRepository backed by PostgreSQL.
func NewPostgresRepository(db *pgxpool.Pool) EventRepository {
	return &postgresEventRepository{db: db}
}

func (r *postgresEventRepository) CheckIdempotency(ctx context.Context, key string) (bool, string, error) {
	hash := idgen.HashKey(key)
	var eventID string
	err := r.db.QueryRow(ctx,
		`SELECT event_id FROM idempotency_keys WHERE key_hash = $1`, hash).Scan(&eventID)
	if err == pgx.ErrNoRows {
		return false, "", nil
	}
	if err != nil {
		return false, "", err
	}
	return true, eventID, nil
}

func (r *postgresEventRepository) StoreIdempotencyKey(ctx context.Context, key, eventID string) error {
	hash := idgen.HashKey(key)
	_, err := r.db.Exec(ctx,
		`INSERT INTO idempotency_keys (key_hash, event_id) VALUES ($1,$2) ON CONFLICT DO NOTHING`,
		hash, eventID,
	)
	return err
}

func (r *postgresEventRepository) EnqueueEvent(ctx context.Context, eventID string, payload []byte) error {
	_, err := r.db.Exec(ctx,
		`INSERT INTO event_queue (event_id, payload) VALUES ($1,$2)`,
		eventID, payload,
	)
	return err
}

func (r *postgresEventRepository) IngestEventDirect(ctx context.Context, evt domain.Event) error {
	_, err := aggregation.NewSQL(aggregation.Sum, r.db).Ingest(ctx, evt)
	return err
}

func (r *postgresEventRepository) InvalidateUsageAggregates(ctx context.Context, customerID, metricKey string, periodStart time.Time) error {
	_, err := r.db.Exec(ctx,
		`DELETE FROM usage_aggregates WHERE customer_id = $1 AND metric_key = $2 AND period_start = $3`,
		customerID, metricKey, periodStart,
	)
	return err
}

func (r *postgresEventRepository) List(ctx context.Context, f ListFilter) ([]domain.Event, error) {
	query := `SELECT id, customer_id, subscription_id, metric_key, value,
	           timestamp, received_at, properties, idempotency_key
	          FROM events WHERE 1=1`
	args := []any{}
	argIdx := 1

	if f.CustomerID != "" {
		query += fmt.Sprintf(` AND customer_id = $%d`, argIdx)
		args = append(args, f.CustomerID)
		argIdx++
	}
	if f.MetricKey != "" {
		query += fmt.Sprintf(` AND metric_key = $%d`, argIdx)
		args = append(args, f.MetricKey)
		argIdx++
	}
	if f.TimestampFrom != nil {
		query += fmt.Sprintf(` AND timestamp >= $%d`, argIdx)
		args = append(args, *f.TimestampFrom)
		argIdx++
	}
	if f.TimestampTo != nil {
		query += fmt.Sprintf(` AND timestamp < $%d`, argIdx)
		args = append(args, *f.TimestampTo)
		argIdx++
	}
	if f.Cursor != "" {
		query += fmt.Sprintf(` AND id > $%d`, argIdx)
		args = append(args, f.Cursor)
		argIdx++
	}
	query += fmt.Sprintf(` ORDER BY id ASC LIMIT $%d`, argIdx)
	args = append(args, f.Limit+1)

	rows, err := r.db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var evts []domain.Event
	for rows.Next() {
		var ev domain.Event
		if err := rows.Scan(&ev.EventID, &ev.CustomerID, &ev.SubscriptionID, &ev.MetricKey,
			&ev.Value, &ev.Timestamp, &ev.ReceivedAt, &ev.Properties, &ev.IdempotencyKey); err != nil {
			continue
		}
		evts = append(evts, ev)
	}
	return evts, rows.Err()
}

func (r *postgresEventRepository) Histogram(ctx context.Context, f HistogramFilter) ([]domain.HistogramBucket, error) {
	// Granularity is pre-validated by the service layer — safe to interpolate.
	q := fmt.Sprintf(`
		SELECT date_trunc('%s', timestamp) AS bucket,
		       COUNT(*)                    AS count,
		       COALESCE(SUM(value), 0)     AS total_value
		FROM events
		WHERE timestamp >= $1 AND timestamp < $2
	`, f.Granularity)
	args := []any{f.From, f.To}
	if f.CustomerID != "" {
		q += fmt.Sprintf(` AND customer_id = $%d`, len(args)+1)
		args = append(args, f.CustomerID)
	}
	q += ` GROUP BY bucket ORDER BY bucket ASC`

	rows, err := r.db.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var buckets []domain.HistogramBucket
	for rows.Next() {
		var b domain.HistogramBucket
		var bucket time.Time
		if err := rows.Scan(&bucket, &b.Count, &b.TotalValue); err != nil {
			continue
		}
		b.Date = bucket.Format("2006-01-02")
		buckets = append(buckets, b)
	}
	return buckets, rows.Err()
}