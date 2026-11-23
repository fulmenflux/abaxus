package events

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// Ingest outcomes, returned by EventService.Ingest as the status string.
const (
	// StatusAccepted: the event is durably queued and will be counted once.
	StatusAccepted = "accepted"
	// StatusIdempotent: the event is already known; nothing was queued.
	StatusIdempotent = "idempotent"
	// StatusQuarantined: the event was set aside by policy (late or too old).
	StatusQuarantined = "quarantined"
	// StatusConflict: the id was already used with different content. The
	// original is kept and the new payload is recorded as an anomaly.
	StatusConflict = "conflict"
)

// EventService defines business operations for the events domain.
//
// The idempotency identity of an event is (project, source, id) where source
// is the CloudEvents source the producer sent (default "default"). The
// endpoint an event arrives through is not part of its identity.
type EventService interface {
	// Ingest validates, applies clock-skew/late-event policy (ADR-002), and
	// durably enqueues a single event. Returns the event ID and one of the
	// Status* constants.
	Ingest(ctx context.Context, input domain.EventInput) (eventID string, status string, err error)
	// IngestBatch ingests multiple events with one queue write, returning
	// per-item results.
	IngestBatch(ctx context.Context, inputs []domain.EventInput) ([]domain.BatchItemResult, error)
	// Backfill stores events synchronously, bypassing the queue, with the same
	// exactly-once guarantee, and invalidates the affected usage aggregates.
	Backfill(ctx context.Context, inputs []domain.EventInput) ([]domain.BatchItemResult, error)
	// List returns a cursor-paginated page of events matching the filter.
	List(ctx context.Context, f ListFilter) (domain.CursorPage[domain.Event], error)
	// Histogram returns time-bucketed event counts and values for the given window.
	// granularity must be one of "day", "week", "month" (validated before calling).
	// metricKey and outcomeType are optional; empty string means no filter.
	Histogram(ctx context.Context, from, to time.Time, granularity, customerID, metricKey, outcomeType string) (domain.HistogramResponse, error)
}
