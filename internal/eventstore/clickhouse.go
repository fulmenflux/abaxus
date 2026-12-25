package eventstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// ClickhouseStore is the EventStore implementation for ClickHouse.
//
// ClickHouse is a column-oriented OLAP database optimised for analytics and
// high-throughput event ingestion. Key differences from the Postgres stores:
//   - Uses ReplacingMergeTree / AggregatingMergeTree engines, so "upsert" is
//     handled by the engine's deduplication pass rather than ON CONFLICT.
//   - Idempotency keys and usage aggregates are still kept in Postgres
//     (ClickhouseStore requires a companion PostgresStore injected at
//     construction time) because transactional writes are not ClickHouse's
//     strength.
//   - Histogram uses toStartOfDay / toStartOfWeek / toStartOfMonth functions.
//   - QueueDepth always returns 0 — ClickHouse is used only as a read/write
//     analytics store, not as the internal event queue.
//
// The db field uses the standard library database/sql interface, satisfied by
// the clickhouse-go/v2 driver (github.com/ClickHouse/clickhouse-go/v2).
type ClickhouseStore struct {
	db   *sql.DB    // ClickHouse connection (clickhouse-go/v2)
	meta EventStore // companion store for idempotency + aggregates (Postgres)
}

// NewClickhouse returns a ClickhouseStore.
//
// db must be a *sql.DB opened with the clickhouse-go/v2 driver.
// meta must be a companion PostgresStore (or compatible EventStore) that
// handles idempotency keys and usage aggregate rows.
func NewClickhouse(db *sql.DB, meta EventStore) *ClickhouseStore {
	return &ClickhouseStore{db: db, meta: meta}
}

// Ingest inserts one event into the ClickHouse events table using an
// async INSERT (fire-and-forget buffering via ClickHouse's native buffer).
// Duplicate detection relies on the ReplacingMergeTree engine's eventual
// deduplication; the idempotency check is done upstream in the repository
// layer using the companion Postgres store.
//
// NOTE (ADR-005 migration): this repo's migrations runner only manages the
// PostgreSQL/TimescaleDB schema (internal/migrations). Operators running the
// ClickHouse backend must apply the equivalent DDL change to their ClickHouse
// events table themselves: rename customer_id/metric_key/timestamp/
// idempotency_key to subject/type/event_time/id, add source/specversion/seq
// columns, and add project_id if not already present.
func (s *ClickhouseStore) Ingest(ctx context.Context, evt domain.Event) (bool, error) {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO events
		 (seq, id, source, specversion, type, subject, subscription_id, value, event_time, received_at, properties, project_id)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		evt.Seq, evt.ID, evt.Source, evt.SpecVersion, evt.Type, evt.Subject,
		evt.Data.SubscriptionID, evt.Data.Value, evt.Time, evt.ReceivedAt, evt.Data.Properties, evt.ProjectID,
	)
	if err != nil {
		return false, fmt.Errorf("clickhouse ingest: %w", err)
	}
	// ClickHouse deduplication is eventual — we report inserted=true and let
	// the engine's ReplacingMergeTree handle duplicates asynchronously.
	return true, nil
}

// UpsertAggregate delegates to the companion meta store (Postgres) because
// ClickHouse does not support row-level transactional upserts. The analytics
// query path reads from ClickHouse; aggregate accounting lives in Postgres.
func (s *ClickhouseStore) UpsertAggregate(ctx context.Context, evt domain.Event, periodStart, periodEnd time.Time) error {
	return s.meta.UpsertAggregate(ctx, evt, periodStart, periodEnd)
}

// CheckIdempotency delegates to the companion meta store.
func (s *ClickhouseStore) CheckIdempotency(ctx context.Context, projectID, keyHash string) (bool, string, error) {
	return s.meta.CheckIdempotency(ctx, projectID, keyHash)
}

// StoreIdempotencyKey delegates to the companion meta store.
func (s *ClickhouseStore) StoreIdempotencyKey(ctx context.Context, projectID, keyHash, eventID string) error {
	return s.meta.StoreIdempotencyKey(ctx, projectID, keyHash, eventID)
}

// DeleteExpiredIdempotencyKeys delegates to the companion meta store.
func (s *ClickhouseStore) DeleteExpiredIdempotencyKeys(ctx context.Context, cutoff time.Time) (int64, error) {
	return s.meta.DeleteExpiredIdempotencyKeys(ctx, cutoff)
}

// InvalidateAggregates delegates to the companion meta store.
func (s *ClickhouseStore) InvalidateAggregates(ctx context.Context, projectID, customerID, metricKey string, periodStart time.Time) error {
	return s.meta.InvalidateAggregates(ctx, projectID, customerID, metricKey, periodStart)
}

// ListEvents reads from the ClickHouse events table. ClickHouse is optimised
// for full-scan analytics queries; cursor-based pagination is implemented via
// ORDER BY id ASC with a WHERE id > cursor filter.
func (s *ClickhouseStore) ListEvents(ctx context.Context, f ListFilter) ([]domain.Event, error) {
	query := `SELECT seq, id, source, specversion, type, subject, subscription_id, value,
	           event_time, received_at, properties
	          FROM events WHERE 1=1`
	args := []any{}

	if f.CustomerID != "" {
		query += ` AND subject = ?`
		args = append(args, f.CustomerID)
	}
	if f.SubscriptionID != "" {
		query += ` AND subscription_id = ?`
		args = append(args, f.SubscriptionID)
	}
	if f.MetricKey != "" {
		query += ` AND type = ?`
		args = append(args, f.MetricKey)
	}
	if f.OutcomeType != "" {
		query += ` AND JSONExtractString(properties, 'outcome_type') = ?`
		args = append(args, f.OutcomeType)
	}
	if f.ProjectID != "" {
		query += ` AND project_id = ?`
		args = append(args, f.ProjectID)
	}
	if f.TimestampFrom != nil {
		query += ` AND event_time >= ?`
		args = append(args, *f.TimestampFrom)
	}
	if f.TimestampTo != nil {
		query += ` AND event_time < ?`
		args = append(args, *f.TimestampTo)
	}
	if f.Cursor != "" {
		query += ` AND seq > ?`
		args = append(args, f.Cursor)
	}
	query += ` ORDER BY seq ASC LIMIT ?`
	args = append(args, f.Limit+1)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("clickhouse list events: %w", err)
	}
	defer func() { _ = rows.Close() }()

	evts := make([]domain.Event, 0, max(f.Limit+1, 0))
	for rows.Next() {
		var ev domain.Event
		if err := rows.Scan(&ev.Seq, &ev.ID, &ev.Source, &ev.SpecVersion, &ev.Type, &ev.Subject,
			&ev.Data.SubscriptionID, &ev.Data.Value, &ev.Time, &ev.ReceivedAt, &ev.Data.Properties); err != nil {
			return nil, fmt.Errorf("clickhouse list events: scan row: %w", err)
		}
		evts = append(evts, ev)
	}
	return evts, rows.Err()
}

// Histogram uses ClickHouse date-truncation functions which are significantly
// faster than standard SQL for time-series analytics over billions of rows.
func (s *ClickhouseStore) Histogram(ctx context.Context, f HistogramFilter) ([]domain.HistogramBucket, error) {
	bucketFn := clickhouseBucketFn(f.Granularity)
	q := fmt.Sprintf(`
		SELECT %s(event_time)    AS bucket,
		       count()           AS count,
		       coalesce(sum(value), 0) AS total_value
		FROM events
		WHERE event_time >= ? AND event_time < ?
	`, bucketFn)
	args := []any{f.From, f.To}
	if f.CustomerID != "" {
		q += ` AND subject = ?`
		args = append(args, f.CustomerID)
	}
	if f.MetricKey != "" {
		q += ` AND type = ?`
		args = append(args, f.MetricKey)
	}
	if f.OutcomeType != "" {
		q += ` AND JSONExtractString(properties, 'outcome_type') = ?`
		args = append(args, f.OutcomeType)
	}
	if f.ProjectID != "" {
		q += ` AND project_id = ?`
		args = append(args, f.ProjectID)
	}
	q += ` GROUP BY bucket ORDER BY bucket ASC`

	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("clickhouse histogram: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var buckets []domain.HistogramBucket
	for rows.Next() {
		var b domain.HistogramBucket
		var bucket time.Time
		if err := rows.Scan(&bucket, &b.Count, &b.TotalValue); err != nil {
			return nil, fmt.Errorf("clickhouse histogram: scan row: %w", err)
		}
		b.Date = bucket.Format("2006-01-02")
		buckets = append(buckets, b)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return buckets, nil
}

// QueueDepth always returns 0 for ClickHouse — the internal event queue is
// maintained in Postgres, not in ClickHouse.
func (s *ClickhouseStore) QueueDepth(_ context.Context) int64 { return 0 }

// clickhouseBucketFn maps the API granularity to a ClickHouse date function.
func clickhouseBucketFn(granularity string) string {
	switch granularity {
	case "week":
		return "toMonday"
	case "month":
		return "toStartOfMonth"
	default: // "day"
		return "toStartOfDay"
	}
}

// ErrClickhouseNotAvailable is returned when the ClickHouse connection is
// unavailable and no operation can be performed.
var ErrClickhouseNotAvailable = errors.New("eventstore: clickhouse connection not available")
