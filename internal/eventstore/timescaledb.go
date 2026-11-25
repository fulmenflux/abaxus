package eventstore

import (
	"context"
	"fmt"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TimescaleStore is the EventStore implementation optimised for TimescaleDB.
//
// TimescaleDB is wire-compatible with PostgreSQL (same pgxpool driver), but
// uses time-series specific features:
//   - time_bucket() instead of date_trunc() for histogram bucketing
//   - Continuous aggregates (cagg_usage_aggregates) instead of a manual
//     usage_aggregates table, where available
//   - Compressed hypertable chunks for the events table
//
// Idempotency key operations are identical to PostgresStore — standard
// Postgres tables are used.
type TimescaleStore struct {
	db *pgxpool.Pool
}

// NewTimescale returns a TimescaleStore backed by the given connection pool.
// The pool must point to a TimescaleDB instance (not plain Postgres).
func NewTimescale(db *pgxpool.Pool) *TimescaleStore {
	return &TimescaleStore{db: db}
}

func (s *TimescaleStore) Ingest(ctx context.Context, evt domain.Event) (bool, error) {
	tag, err := s.db.Exec(ctx,
		`INSERT INTO events
		 (seq, id, source, specversion, type, subject, subscription_id, value, event_time, received_at, properties, project_id)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
		 ON CONFLICT (project_id, source, id, event_time) DO NOTHING`,
		evt.Seq, evt.ID, evt.Source, evt.SpecVersion, evt.Type, evt.Subject,
		evt.Data.SubscriptionID, evt.Data.Value, evt.Time, evt.ReceivedAt, evt.Data.Properties, evt.ProjectID,
	)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// UpsertAggregate updates the usage_aggregates table.
// When TimescaleDB continuous aggregates are enabled, this may become a no-op
// because cagg_usage_aggregates refreshes automatically from the hypertable.
// The implementation here keeps the materialised-table approach for
// compatibility with the existing schema.
func (s *TimescaleStore) UpsertAggregate(ctx context.Context, evt domain.Event, periodStart, periodEnd time.Time) error {
	_, err := s.db.Exec(ctx,
		`INSERT INTO usage_aggregates
		 (customer_id, metric_key, period_start, period_end, agg_value, event_count, updated_at, project_id)
		 VALUES ($1,$2,$3,$4,$5,1,NOW(),$6)
		 ON CONFLICT (project_id, customer_id, metric_key, period_start) DO UPDATE
		 SET agg_value   = usage_aggregates.agg_value + EXCLUDED.agg_value,
		     event_count = usage_aggregates.event_count + 1,
		     updated_at  = NOW()`,
		evt.Subject, evt.Type, periodStart, periodEnd, evt.Data.Value, projectOrDefault(evt.ProjectID),
	)
	return err
}

func (s *TimescaleStore) CheckIdempotency(ctx context.Context, projectID, keyHash string) (bool, string, error) {
	var eventID string
	err := s.db.QueryRow(ctx,
		`SELECT event_id FROM idempotency_keys WHERE project_id = $1 AND key_hash = $2`, projectID, keyHash,
	).Scan(&eventID)
	if err == pgx.ErrNoRows {
		return false, "", nil
	}
	if err != nil {
		return false, "", err
	}
	return true, eventID, nil
}

func (s *TimescaleStore) StoreIdempotencyKey(ctx context.Context, projectID, keyHash, eventID string) error {
	_, err := s.db.Exec(ctx,
		`INSERT INTO idempotency_keys (project_id, key_hash, event_id) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING`,
		projectID, keyHash, eventID,
	)
	return err
}

func (s *TimescaleStore) DeleteExpiredIdempotencyKeys(ctx context.Context, cutoff time.Time) (int64, error) {
	tag, err := s.db.Exec(ctx, `DELETE FROM idempotency_keys WHERE created_at < $1`, cutoff)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func (s *TimescaleStore) InvalidateAggregates(ctx context.Context, projectID, customerID, metricKey string, periodStart time.Time) error {
	_, err := s.db.Exec(ctx,
		`DELETE FROM usage_aggregates WHERE project_id = $1 AND customer_id = $2 AND metric_key = $3 AND period_start = $4`,
		projectOrDefault(projectID), customerID, metricKey, periodStart,
	)
	return err
}

// ListEvents queries the hypertable directly. TimescaleDB's chunk exclusion
// automatically prunes irrelevant time chunks when timestamp filters are present.
func (s *TimescaleStore) ListEvents(ctx context.Context, f ListFilter) ([]domain.Event, error) {
	query := `SELECT seq, id, source, specversion, type, subject, subscription_id, value,
	           event_time, received_at, properties
	          FROM events WHERE 1=1`
	args := []any{}
	idx := 1

	if f.CustomerID != "" {
		query += fmt.Sprintf(` AND subject = $%d`, idx)
		args = append(args, f.CustomerID)
		idx++
	}
	if f.SubscriptionID != "" {
		query += fmt.Sprintf(` AND subscription_id = $%d`, idx)
		args = append(args, f.SubscriptionID)
		idx++
	}
	if f.MetricKey != "" {
		query += fmt.Sprintf(` AND type = $%d`, idx)
		args = append(args, f.MetricKey)
		idx++
	}
	if f.OutcomeType != "" {
		query += fmt.Sprintf(` AND properties->>'outcome_type' = $%d`, idx)
		args = append(args, f.OutcomeType)
		idx++
	}
	if f.ProjectID != "" {
		query += fmt.Sprintf(` AND project_id = $%d`, idx)
		args = append(args, f.ProjectID)
		idx++
	}
	if f.TimestampFrom != nil {
		query += fmt.Sprintf(` AND event_time >= $%d`, idx)
		args = append(args, *f.TimestampFrom)
		idx++
	}
	if f.TimestampTo != nil {
		query += fmt.Sprintf(` AND event_time < $%d`, idx)
		args = append(args, *f.TimestampTo)
		idx++
	}
	if f.Cursor != "" {
		query += fmt.Sprintf(` AND seq > $%d`, idx)
		args = append(args, f.Cursor)
		idx++
	}
	query += fmt.Sprintf(` ORDER BY seq ASC LIMIT $%d`, idx)
	args = append(args, f.Limit+1)

	rows, err := s.db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var evts []domain.Event
	for rows.Next() {
		var ev domain.Event
		if err := rows.Scan(&ev.Seq, &ev.ID, &ev.Source, &ev.SpecVersion, &ev.Type, &ev.Subject,
			&ev.Data.SubscriptionID, &ev.Data.Value, &ev.Time, &ev.ReceivedAt, &ev.Data.Properties); err != nil {
			continue
		}
		evts = append(evts, ev)
	}
	return evts, rows.Err()
}

// Histogram uses time_bucket() for efficient time-series bucketing.
// TimescaleDB's parallel query engine processes hypertable chunks concurrently,
// which is significantly faster than date_trunc() on large datasets.
func (s *TimescaleStore) Histogram(ctx context.Context, f HistogramFilter) ([]domain.HistogramBucket, error) {
	bucketExpr := timescaleBucket(f.Granularity)
	q := fmt.Sprintf(`
		SELECT time_bucket('%s', event_time) AS bucket,
		       COUNT(*)                      AS count,
		       COALESCE(SUM(value), 0)       AS total_value
		FROM events
		WHERE event_time >= $1 AND event_time < $2
	`, bucketExpr)
	args := []any{f.From, f.To}
	if f.CustomerID != "" {
		q += fmt.Sprintf(` AND subject = $%d`, len(args)+1)
		args = append(args, f.CustomerID)
	}
	if f.MetricKey != "" {
		q += fmt.Sprintf(` AND type = $%d`, len(args)+1)
		args = append(args, f.MetricKey)
	}
	if f.OutcomeType != "" {
		q += fmt.Sprintf(` AND properties->>'outcome_type' = $%d`, len(args)+1)
		args = append(args, f.OutcomeType)
	}
	if f.ProjectID != "" {
		q += fmt.Sprintf(` AND project_id = $%d`, len(args)+1)
		args = append(args, f.ProjectID)
	}
	q += ` GROUP BY bucket ORDER BY bucket ASC`

	rows, err := s.db.Query(ctx, q, args...)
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

// QueueDepth returns the pending event_queue depth.
// TimescaleDB does not hypertable the event_queue table, so this is a plain
// Postgres COUNT query.
func (s *TimescaleStore) QueueDepth(ctx context.Context) int64 {
	var depth int64
	_ = s.db.QueryRow(ctx, `SELECT COUNT(*) FROM event_queue WHERE status = 'pending'`).Scan(&depth)
	return depth
}

// timescaleBucket maps the API granularity string to a time_bucket interval literal.
func timescaleBucket(granularity string) string {
	switch granularity {
	case "week":
		return "7 days"
	case "month":
		return "1 month"
	default: // "day"
		return "1 day"
	}
}
