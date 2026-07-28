package events

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/queue"
)

// eventRepository is the generic EventRepository implementation.
// It delegates all storage operations to an EventStore (Postgres, TimescaleDB,
// ClickHouse, …) and event transport to a Queue — both injected at construction
// time. No storage-specific code lives here.
type eventRepository struct {
	store eventstore.EventStore
	queue queue.Queue
}

// NewRepository returns an EventRepository backed by the given EventStore and Queue.
// Use this everywhere a repository is constructed; the concrete store backend is
// chosen at startup and carried in container.App.EventStore.
func NewRepository(store eventstore.EventStore, q queue.Queue) EventRepository {
	return &eventRepository{store: store, queue: q}
}

// NewPostgresRepository is kept for call-sites that were created before the
// EventStore abstraction. It is a thin shim and will be removed once all
// callers are migrated to NewRepository.
//
// Deprecated: inject an EventStore via the application container instead.
func NewPostgresRepository(store eventstore.EventStore, q queue.Queue) EventRepository {
	return NewRepository(store, q)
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
