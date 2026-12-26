package eventstore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/jackc/pgx/v5"
)

// ClickhouseStore keeps PostgreSQL as the source of truth and mirrors events
// to ClickHouse for the event list and histogram.
//
// Every write goes through the embedded PostgresStore exactly as with the
// postgres backend: idempotency keys, the events table and the usage
// aggregates commit together in one PostgreSQL transaction, so billing, which
// reads PostgreSQL, is unaffected by ClickHouse. The events a batch stored
// are then inserted into ClickHouse as one block, inside that transaction,
// before it commits. If the ClickHouse insert fails the batch fails and is
// retried, so the mirror does not silently fall behind.
//
// A replay after a crash between the ClickHouse insert and the PostgreSQL
// commit inserts the same events again. The block carries a deduplication
// token derived from its events, and the table is a ReplacingMergeTree keyed
// on the event identity, so the repeat is dropped at insert or merged away;
// reads use FINAL and see one copy either way. The remaining gap: if the
// PostgreSQL commit fails and the batch is never sent again (a producer that
// gives up after an error), ClickHouse holds events PostgreSQL does not.
type ClickhouseStore struct {
	*PostgresStore
	ch *sql.DB
}

// NewClickhouse returns a ClickhouseStore. ch must be opened with
// OpenClickhouse; pg is the PostgreSQL store that holds the source of truth.
func NewClickhouse(ch *sql.DB, pg *PostgresStore) *ClickhouseStore {
	return &ClickhouseStore{PostgresStore: pg, ch: ch}
}

var (
	_ EventStore  = (*ClickhouseStore)(nil)
	_ BatchWriter = (*ClickhouseStore)(nil)
	_ KeyLookup   = (*ClickhouseStore)(nil)
)

// ClickHouse connection pool limits. database/sql's defaults are unlimited
// open connections and two idle ones, which under concurrency opens and
// closes a connection (TCP and handshake) per statement above the idle two.
const (
	clickhouseMaxOpen     = 8
	clickhouseMaxIdle     = 8
	clickhouseMaxLifetime = 30 * time.Minute
)

// OpenClickhouse opens a pooled connection from a DSN such as
// clickhouse://user:pass@host:9000/db, checks it and creates the events
// table if it does not exist.
func OpenClickhouse(ctx context.Context, dsn string) (*sql.DB, error) {
	opts, err := clickhouse.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("clickhouse dsn: %w", err)
	}
	db := clickhouse.OpenDB(opts)
	db.SetMaxOpenConns(clickhouseMaxOpen)
	db.SetMaxIdleConns(clickhouseMaxIdle)
	db.SetConnMaxLifetime(clickhouseMaxLifetime)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("clickhouse ping: %w", err)
	}
	if err := ClickhouseSchema(ctx, db); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

// ClickhouseSchema creates the mirror table. It is idempotent.
//
// The sorting key starts with what the reads filter on (project, customer,
// metric, time) and ends with the event identity (source, id), so that
// ReplacingMergeTree collapses repeats of one event and nothing else.
// outcome_type is extracted from the properties once, at insert, instead of
// parsing the JSON of every row a filtered read touches. The deduplication
// window makes a replayed block with the same token a no-op.
func ClickhouseSchema(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS events (
			project_id      LowCardinality(String),
			subject         String,
			type            LowCardinality(String),
			event_time      DateTime64(6, 'UTC'),
			source          LowCardinality(String),
			id              String,
			seq             String,
			specversion     LowCardinality(String),
			subscription_id String,
			value           Decimal(38, 10),
			received_at     DateTime64(6, 'UTC'),
			properties      String,
			outcome_type    LowCardinality(String) MATERIALIZED JSONExtractString(properties, 'outcome_type')
		) ENGINE = ReplacingMergeTree
		PARTITION BY toYYYYMM(event_time)
		ORDER BY (project_id, subject, type, event_time, source, id)
		SETTINGS non_replicated_deduplication_window = 10000`); err != nil {
		return fmt.Errorf("clickhouse schema: %w", err)
	}
	return nil
}

// WriteBatch stores the batch in PostgreSQL inside tx, as PostgresStore does,
// and mirrors the events it stored to ClickHouse before returning, so the
// caller's commit follows a successful mirror.
func (s *ClickhouseStore) WriteBatch(ctx context.Context, tx pgx.Tx, evts []domain.Event, mode WriteMode) (WriteResult, error) {
	res, err := writeBatch(ctx, tx, evts, mode)
	if err != nil {
		return res, err
	}
	fresh := make([]domain.Event, 0, res.Inserted)
	for i, o := range res.Outcomes {
		if o == OutcomeNew {
			fresh = append(fresh, evts[i])
		}
	}
	if err := s.mirror(ctx, fresh); err != nil {
		return res, err
	}
	return res, nil
}

// Ingest is the single-event path (a Kafka queue cannot join the
// transaction). It claims the key and stores the event in PostgreSQL and
// mirrors it before that commits. The aggregate stays the caller's concern.
func (s *ClickhouseStore) Ingest(ctx context.Context, evt domain.Event) (bool, error) {
	return ingestOneThen(ctx, s.db, evt, func() error { return s.mirror(ctx, []domain.Event{evt}) })
}

// mirror inserts events into ClickHouse as one block. The deduplication
// token is a hash of the events' identities, so a replay of the same events
// is recognised whatever order they come in.
func (s *ClickhouseStore) mirror(ctx context.Context, evts []domain.Event) error {
	if len(evts) == 0 {
		return nil
	}
	ids := make([]string, len(evts))
	for i := range evts {
		e := &evts[i]
		ids[i] = projectOrDefault(e.ProjectID) + "\x00" + e.Source + "\x00" + e.ID
	}
	sort.Strings(ids)
	h := sha256.New()
	for _, id := range ids {
		h.Write([]byte(id))
		h.Write([]byte{0})
	}
	ctx = clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{
		"insert_deduplicate":         1,
		"insert_deduplication_token": hex.EncodeToString(h.Sum(nil)),
	}))

	tx, err := s.ch.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("clickhouse mirror: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.PrepareContext(ctx, `INSERT INTO events
		(project_id, subject, type, event_time, source, id, seq, specversion, subscription_id, value, received_at, properties)`)
	if err != nil {
		return fmt.Errorf("clickhouse mirror: %w", err)
	}
	defer func() { _ = stmt.Close() }()
	for i := range evts {
		e := &evts[i]
		if _, err := stmt.ExecContext(ctx, projectOrDefault(e.ProjectID), e.Subject, e.Type, e.Time.UTC(), e.Source, e.ID,
			e.Seq, e.SpecVersion, e.Data.SubscriptionID, e.Data.Value, e.ReceivedAt.UTC(), string(e.Data.Properties)); err != nil {
			return fmt.Errorf("clickhouse mirror: append: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("clickhouse mirror: send: %w", err)
	}
	return nil
}

// ListEvents reads the mirror. FINAL collapses an event inserted twice by a
// replay that the token did not catch.
func (s *ClickhouseStore) ListEvents(ctx context.Context, f ListFilter) ([]domain.Event, error) {
	query := `SELECT seq, id, source, specversion, type, subject, subscription_id, value,
	           event_time, received_at, properties
	          FROM events FINAL WHERE 1=1`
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
		query += ` AND outcome_type = ?`
		args = append(args, f.OutcomeType)
	}
	if f.ProjectID != "" {
		query += ` AND project_id = ?`
		args = append(args, f.ProjectID)
	}
	if f.TimestampFrom != nil {
		query += ` AND event_time >= ?`
		args = append(args, f.TimestampFrom.UTC())
	}
	if f.TimestampTo != nil {
		query += ` AND event_time < ?`
		args = append(args, f.TimestampTo.UTC())
	}
	if f.Cursor != "" {
		query += ` AND seq > ?`
		args = append(args, f.Cursor)
	}
	query += ` ORDER BY seq ASC LIMIT ?`
	args = append(args, f.Limit+1)

	rows, err := s.ch.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("clickhouse list events: %w", err)
	}
	defer func() { _ = rows.Close() }()

	evts := make([]domain.Event, 0, max(f.Limit+1, 0))
	for rows.Next() {
		var ev domain.Event
		var props string
		if err := rows.Scan(&ev.Seq, &ev.ID, &ev.Source, &ev.SpecVersion, &ev.Type, &ev.Subject,
			&ev.Data.SubscriptionID, &ev.Data.Value, &ev.Time, &ev.ReceivedAt, &props); err != nil {
			return nil, fmt.Errorf("clickhouse list events: scan row: %w", err)
		}
		if props != "" {
			ev.Data.Properties = json.RawMessage(props)
		}
		evts = append(evts, ev)
	}
	return evts, rows.Err()
}

// Histogram reads the mirror, bucketing with ClickHouse's date functions.
func (s *ClickhouseStore) Histogram(ctx context.Context, f HistogramFilter) ([]domain.HistogramBucket, error) {
	q := fmt.Sprintf(`
		SELECT %s(event_time)          AS bucket,
		       count()                 AS count,
		       sum(value)              AS total_value
		FROM events FINAL
		WHERE event_time >= ? AND event_time < ?
	`, clickhouseBucketFn(f.Granularity))
	args := []any{f.From.UTC(), f.To.UTC()}
	if f.CustomerID != "" {
		q += ` AND subject = ?`
		args = append(args, f.CustomerID)
	}
	if f.MetricKey != "" {
		q += ` AND type = ?`
		args = append(args, f.MetricKey)
	}
	if f.OutcomeType != "" {
		q += ` AND outcome_type = ?`
		args = append(args, f.OutcomeType)
	}
	if f.ProjectID != "" {
		q += ` AND project_id = ?`
		args = append(args, f.ProjectID)
	}
	q += ` GROUP BY bucket ORDER BY bucket ASC`

	rows, err := s.ch.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("clickhouse histogram: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var buckets []domain.HistogramBucket
	for rows.Next() {
		var b domain.HistogramBucket
		var bucket time.Time
		var count uint64
		if err := rows.Scan(&bucket, &count, &b.TotalValue); err != nil {
			return nil, fmt.Errorf("clickhouse histogram: scan row: %w", err)
		}
		b.Count = int64(count)
		b.Date = bucket.Format("2006-01-02")
		buckets = append(buckets, b)
	}
	return buckets, rows.Err()
}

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
