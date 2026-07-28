package events

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/eventstore"
)

// EventRepository defines data access operations for the events domain.
// The generic implementation lives in repository_postgres.go and is backed
// by an EventStore (see internal/eventstore). Swapping the storage backend
// (Postgres → TimescaleDB → ClickHouse) requires only a one-line change in
// main.go — handler and service code are unaffected.
type EventRepository interface {
	// CheckIdempotency returns (true, existingID, nil) if the (source, id) pair
	// was seen before within this project.
	CheckIdempotency(ctx context.Context, projectID, source, id string) (isDup bool, existingID string, err error)
	// StoreIdempotencyKey persists a (source, id) → eventID mapping for this project.
	StoreIdempotencyKey(ctx context.Context, projectID, source, id, eventID string) error
	// EnqueueEvent inserts a validated event payload into the processing queue.
	EnqueueEvent(ctx context.Context, eventID string, payload []byte) error
	// IngestEventDirect writes an event directly into the events table (backfill path).
	IngestEventDirect(ctx context.Context, evt domain.Event) error
	// InvalidateUsageAggregates removes stale aggregate rows after a backfill.
	InvalidateUsageAggregates(ctx context.Context, customerID, metricKey string, periodStart time.Time) error
	// List returns events matching the filter (Limit+1 rows fetched for HasMore detection).
	List(ctx context.Context, f ListFilter) ([]domain.Event, error)
	// Histogram returns time-bucketed event counts and values.
	Histogram(ctx context.Context, f HistogramFilter) ([]domain.HistogramBucket, error)

	// GetMetricPolicy returns the clock-skew tolerance, late-event policy, and
	// kind (ADR-002/ADR-006) configured for metricKey. Returns pgx.ErrNoRows
	// if the metric isn't registered — callers fall back to config defaults,
	// since metric pre-registration isn't required at ingest time today.
	GetMetricPolicy(ctx context.Context, projectID, metricKey string) (clockSkewToleranceSeconds int, lateEventPolicy string, kind string, err error)
	// QuarantineEvent persists evt (with reason) to quarantined_events instead
	// of the events table — used by the 'quarantine' late-event policy.
	QuarantineEvent(ctx context.Context, evt domain.Event, reason string) error
}

// ListFilter is an alias for eventstore.ListFilter. Using the same underlying
// type means no conversion is needed when passing values to the EventStore.
type ListFilter = eventstore.ListFilter

// HistogramFilter is an alias for eventstore.HistogramFilter.
type HistogramFilter = eventstore.HistogramFilter
