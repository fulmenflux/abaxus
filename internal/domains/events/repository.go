package events

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/abaxus/abaxus-api/internal/queue"
)

// EventRepository defines data access operations for the events domain.
// The generic implementation lives in repository_postgres.go and is backed
// by an EventStore (see internal/eventstore) and a Queue. Swapping the storage
// backend (Postgres → TimescaleDB → ClickHouse) is a one-line change in
// main.go; handler and service code are unaffected.
type EventRepository interface {
	// LookupKeys reports which events already exist, with one query for the
	// whole set. The answer is advisory (it lets an endpoint say "duplicate"
	// at once); the decision that counts is made by WriteDirect or the worker.
	LookupKeys(ctx context.Context, refs []eventstore.KeyRef) (map[eventstore.KeyRef]eventstore.KeyInfo, error)

	// Enqueue publishes validated events for the worker in a single round trip.
	Enqueue(ctx context.Context, items []queue.Item) error

	// WriteDirect stores events synchronously, bypassing the queue (backfill),
	// with the same exactly-once guarantee as the worker. It reports an outcome
	// per input event.
	WriteDirect(ctx context.Context, evts []domain.Event, mode eventstore.WriteMode) (eventstore.WriteResult, error)

	// List returns events matching the filter (Limit+1 rows fetched for HasMore detection).
	List(ctx context.Context, f ListFilter) ([]domain.Event, error)
	// Histogram returns time-bucketed event counts and values.
	Histogram(ctx context.Context, f HistogramFilter) ([]domain.HistogramBucket, error)

	// GetMetricPolicy returns the clock-skew tolerance, late-event policy, and
	// kind (ADR-002/ADR-006) configured for metricKey. Returns pgx.ErrNoRows
	// if the metric isn't registered; the service then applies the defaults,
	// since metric pre-registration isn't required at ingest time.
	GetMetricPolicy(ctx context.Context, projectID, metricKey string) (clockSkewToleranceSeconds int, lateEventPolicy string, kind string, err error)
	// HardCap returns the hard-cap budget of a customer and metric with this
	// month's usage, or found=false when there is none.
	HardCap(ctx context.Context, projectID, customerID, metricKey string, periodStart time.Time) (CapState, bool, error)
	// QuarantineEvent persists evt (with reason) to quarantined_events instead
	// of the events table.
	QuarantineEvent(ctx context.Context, evt domain.Event, reason string) error
}

// ListFilter is an alias for eventstore.ListFilter. Using the same underlying
// type means no conversion is needed when passing values to the EventStore.
type ListFilter = eventstore.ListFilter

// HistogramFilter is an alias for eventstore.HistogramFilter.
type HistogramFilter = eventstore.HistogramFilter
