package eventstore

import (
	"context"
	"fmt"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresStore is the EventStore implementation for standard PostgreSQL.
// It satisfies the EventStore interface and is safe for concurrent use.
type PostgresStore struct {
	db *pgxpool.Pool
}

// NewPostgres returns a PostgresStore backed by the given connection pool.
func NewPostgres(db *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{db: db}
}

func (s *PostgresStore) Ingest(ctx context.Context, evt domain.Event) (bool, error) {
	return ingestOne(ctx, s.db, evt)
}

func (s *PostgresStore) UpsertAggregate(ctx context.Context, evt domain.Event, periodStart, periodEnd time.Time) error {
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

func (s *PostgresStore) CheckIdempotency(ctx context.Context, projectID, keyHash string) (bool, string, error) {
	var eventID string
	err := s.db.QueryRow(ctx,
		`SELECT event_id FROM idempotency_keys WHERE project_id = $1 AND key_hash = $2`, projectID, storedKey(keyHash),
	).Scan(&eventID)
	if err == pgx.ErrNoRows {
		return false, "", nil
	}
	if err != nil {
		return false, "", err
	}
	return true, eventID, nil
}

func (s *PostgresStore) StoreIdempotencyKey(ctx context.Context, projectID, keyHash, eventID string) error {
	_, err := s.db.Exec(ctx,
		`INSERT INTO idempotency_keys (project_id, key_hash, event_id) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
		projectID, storedKey(keyHash), eventID,
	)
	return err
}

func (s *PostgresStore) DeleteExpiredIdempotencyKeys(ctx context.Context, cutoff time.Time) (int64, error) {
	tag, err := s.db.Exec(ctx, `DELETE FROM idempotency_keys WHERE created_at < $1`, cutoff)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func (s *PostgresStore) InvalidateAggregates(ctx context.Context, projectID, customerID, metricKey string, periodStart time.Time) error {
	_, err := s.db.Exec(ctx,
		`DELETE FROM usage_aggregates WHERE project_id = $1 AND customer_id = $2 AND metric_key = $3 AND period_start = $4`,
		projectOrDefault(projectID), customerID, metricKey, periodStart,
	)
	return err
}

func (s *PostgresStore) ListEvents(ctx context.Context, f ListFilter) ([]domain.Event, error) {
	// subscription_id is nullable (rows from before it was always written,
	// or written by hand) and scans into a string, hence the COALESCE.
	query := `SELECT seq, id, source, specversion, type, subject, COALESCE(subscription_id, ''), value,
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

	evts := make([]domain.Event, 0, max(f.Limit+1, 0))
	for rows.Next() {
		var ev domain.Event
		if err := rows.Scan(&ev.Seq, &ev.ID, &ev.Source, &ev.SpecVersion, &ev.Type, &ev.Subject,
			&ev.Data.SubscriptionID, &ev.Data.Value, &ev.Time, &ev.ReceivedAt, &ev.Data.Properties); err != nil {
			// A row that cannot be read is an error, not a gap: paging is by
			// seq, so a skipped row would be missing from every page.
			return nil, fmt.Errorf("list events: scan row: %w", err)
		}
		evts = append(evts, ev)
	}
	return evts, rows.Err()
}

func (s *PostgresStore) Histogram(ctx context.Context, f HistogramFilter) ([]domain.HistogramBucket, error) {
	// Granularity is pre-validated by the service layer — safe to interpolate.
	return histogram(ctx, s.db, fmt.Sprintf(`date_trunc('%s', event_time)`, f.Granularity), f)
}

// histogram counts and sums events per bucket; bucketExpr is the SQL that
// maps event_time to the start of its bucket.
func histogram(ctx context.Context, db *pgxpool.Pool, bucketExpr string, f HistogramFilter) ([]domain.HistogramBucket, error) {
	q := `
		SELECT ` + bucketExpr + ` AS bucket,
		       COUNT(*)                AS count,
		       COALESCE(SUM(value), 0) AS total_value
		FROM events
		WHERE event_time >= $1 AND event_time < $2
	`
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

	rows, err := db.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var buckets []domain.HistogramBucket
	for rows.Next() {
		var b domain.HistogramBucket
		var bucket time.Time
		if err := rows.Scan(&bucket, &b.Count, &b.TotalValue); err != nil {
			return nil, fmt.Errorf("histogram: scan row: %w", err)
		}
		b.Date = bucket.Format("2006-01-02")
		buckets = append(buckets, b)
	}
	return buckets, rows.Err()
}

func (s *PostgresStore) QueueDepth(ctx context.Context) int64 {
	var depth int64
	_ = s.db.QueryRow(ctx, `SELECT COUNT(*) FROM event_queue WHERE status = 'pending'`).Scan(&depth)
	return depth
}
