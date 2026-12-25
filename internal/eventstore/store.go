// Package eventstore defines the EventStore abstraction and its implementations.
//
// EventStore is the single storage layer for all event-domain operations:
// ingestion, idempotency, listing, histogram, and aggregate management.
//
// Implementations:
//   - PostgresStore  — standard PostgreSQL (pgxpool)
//   - TimescaleStore — PostgresStore with time_bucket() histograms (same schema, no hypertable)
//   - ClickhouseStore — ClickHouse via database/sql
package eventstore

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// EventStore abstracts every storage-layer operation required by the events
// domain and the background processing worker. Callers depend only on this
// interface; the concrete backend (Postgres, TimescaleDB, ClickHouse) is
// chosen at startup and injected through the application container.
type EventStore interface {
	// Ingest inserts one event into the events table.
	// Returns (true, nil) when the row was inserted, (false, nil) when the
	// event is a duplicate (idempotency_key conflict), and (false, err) on error.
	Ingest(ctx context.Context, evt domain.Event) (inserted bool, err error)

	// UpsertAggregate atomically increments the usage aggregate row for the
	// billing period that contains evt. Called by the queue worker immediately
	// after a successful Ingest.
	UpsertAggregate(ctx context.Context, evt domain.Event, periodStart, periodEnd time.Time) error

	// CheckIdempotency returns (found, existingEventID, err) for the given
	// project and pre-hashed CloudEvents (source, id) pair. Scoping by
	// projectID keeps dedup identity per-tenant (ADR-003/ADR-005): two
	// projects may reuse the same source+id without colliding.
	CheckIdempotency(ctx context.Context, projectID, keyHash string) (found bool, eventID string, err error)

	// StoreIdempotencyKey persists a (projectID, keyHash) → eventID mapping.
	StoreIdempotencyKey(ctx context.Context, projectID, keyHash, eventID string) error

	// DeleteExpiredIdempotencyKeys removes keys older than cutoff and returns
	// the number of rows deleted. Returns 0 without error for backends that
	// manage key expiry internally.
	DeleteExpiredIdempotencyKeys(ctx context.Context, cutoff time.Time) (int64, error)

	// InvalidateAggregates removes stale aggregate rows for a specific customer,
	// metric, and billing period — used by the backfill path.
	InvalidateAggregates(ctx context.Context, projectID, customerID, metricKey string, periodStart time.Time) error

	// ListEvents returns events matching the filter. The caller requests Limit+1
	// rows and uses the extra row to detect HasMore.
	ListEvents(ctx context.Context, f ListFilter) ([]domain.Event, error)

	// Histogram returns time-bucketed event counts and summed values.
	Histogram(ctx context.Context, f HistogramFilter) ([]domain.HistogramBucket, error)

	// QueueDepth returns the number of pending messages in the internal event
	// queue. Returns 0 for backends that do not maintain an internal queue.
	QueueDepth(ctx context.Context) int64
}

// ListFilter holds query parameters for event listing.
type ListFilter struct {
	CustomerID     string
	SubscriptionID string
	MetricKey      string
	OutcomeType    string // filters properties->>'outcome_type'
	ProjectID      string
	Cursor         string
	TimestampFrom  *time.Time
	TimestampTo    *time.Time
	Limit          int
}

// HistogramFilter holds query parameters for histogram queries.
type HistogramFilter struct {
	From        time.Time
	To          time.Time
	Granularity string // pre-validated: "day" | "week" | "month"
	CustomerID  string
	MetricKey   string
	OutcomeType string // filters properties->>'outcome_type'
	ProjectID   string
}
