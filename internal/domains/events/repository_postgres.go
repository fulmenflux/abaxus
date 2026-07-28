package events

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/queue"
	"github.com/jackc/pgx/v5/pgxpool"
)

// eventRepository is the generic EventRepository implementation.
// It delegates high-volume event storage to an EventStore (Postgres,
// TimescaleDB, ClickHouse, …) and event transport to a Queue — both pluggable
// backends injected at construction time. metrics/quarantined_events are
// administrative Postgres tables, not part of the pluggable storage concern
// (mirrors how the usage domain queries `metrics` directly), so db is used
// directly for those two methods only.
type eventRepository struct {
	store eventstore.EventStore
	queue queue.Queue
	db    *pgxpool.Pool
}

// NewRepository returns an EventRepository backed by the given EventStore,
// Queue, and database pool. Use this everywhere a repository is constructed;
// the concrete store backend is chosen at startup and carried in container.App.
func NewRepository(store eventstore.EventStore, q queue.Queue, db *pgxpool.Pool) EventRepository {
	return &eventRepository{store: store, queue: q, db: db}
}

// NewPostgresRepository is kept for call-sites that were created before the
// EventStore abstraction. It is a thin shim and will be removed once all
// callers are migrated to NewRepository.
//
// Deprecated: inject an EventStore via the application container instead.
func NewPostgresRepository(store eventstore.EventStore, q queue.Queue, db *pgxpool.Pool) EventRepository {
	return NewRepository(store, q, db)
}

// idempotencyHash derives the dedup key hash from the CloudEvents identity
// pair. Per ADR-003/ADR-005, (source, id) — not id alone — is the unit of
// identity; project scoping is handled separately by the caller (project_id
// is a plain column, not part of the hash, so it stays queryable/indexable).
func idempotencyHash(source, id string) string {
	return idgen.HashKey(source + "\x1f" + id)
}

func (r *eventRepository) CheckIdempotency(ctx context.Context, projectID, source, id string) (bool, string, error) {
	return r.store.CheckIdempotency(ctx, projectID, idempotencyHash(source, id))
}

func (r *eventRepository) StoreIdempotencyKey(ctx context.Context, projectID, source, id, eventID string) error {
	return r.store.StoreIdempotencyKey(ctx, projectID, idempotencyHash(source, id), eventID)
}

func (r *eventRepository) EnqueueEvent(ctx context.Context, eventID string, payload []byte) error {
	return r.queue.Publish(ctx, eventID, payload)
}

func (r *eventRepository) IngestEventDirect(ctx context.Context, evt domain.Event) error {
	_, err := r.store.Ingest(ctx, evt)
	return err
}

func (r *eventRepository) InvalidateUsageAggregates(ctx context.Context, customerID, metricKey string, periodStart time.Time) error {
	return r.store.InvalidateAggregates(ctx, customerID, metricKey, periodStart)
}

func (r *eventRepository) List(ctx context.Context, f ListFilter) ([]domain.Event, error) {
	return r.store.ListEvents(ctx, eventstore.ListFilter(f))
}

func (r *eventRepository) Histogram(ctx context.Context, f HistogramFilter) ([]domain.HistogramBucket, error) {
	return r.store.Histogram(ctx, eventstore.HistogramFilter(f))
}

func (r *eventRepository) GetMetricPolicy(ctx context.Context, projectID, metricKey string) (int, string, string, error) {
	q := `SELECT clock_skew_tolerance_seconds, late_event_policy, kind FROM metrics WHERE key = $1`
	args := []any{metricKey}
	if projectID != "" {
		q += ` AND project_id = $2`
		args = append(args, projectID)
	}
	var clockSkewSeconds int
	var lateEventPolicy, kind string
	err := r.db.QueryRow(ctx, q, args...).Scan(&clockSkewSeconds, &lateEventPolicy, &kind)
	return clockSkewSeconds, lateEventPolicy, kind, err
}

func (r *eventRepository) QuarantineEvent(ctx context.Context, evt domain.Event, reason string) error {
	_, err := r.db.Exec(ctx,
		`INSERT INTO quarantined_events
		 (seq, id, source, specversion, type, subject, subscription_id, value, event_time, received_at, properties, project_id, reason)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`,
		evt.Seq, evt.ID, evt.Source, evt.SpecVersion, evt.Type, evt.Subject,
		evt.Data.SubscriptionID, evt.Data.Value, evt.Time, evt.ReceivedAt, evt.Data.Properties, evt.ProjectID, reason,
	)
	return err
}
