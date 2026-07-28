package events

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// Ingest-channel constants — the CloudEvents `source` attribute is always
// server-assigned from the endpoint that received the event (ADR-005);
// callers never set it themselves.
const (
	SourceREST     = "/ingest/rest"
	SourceBatch    = "/ingest/batch"
	SourceBackfill = "/ingest/backfill"
	SourceKafka    = "/ingest/kafka"
)

// EventService defines business operations for the events domain.
type EventService interface {
	// Ingest validates, applies clock-skew/late-event policy (ADR-002),
	// deduplicates, and enqueues a single event. source is one of the
	// Source* constants above, set by the caller (handler or subscriber)
	// based on which ingest channel received it.
	// Returns the event ID and one of the Status* constants (accepted,
	// idempotent, quarantined).
	Ingest(ctx context.Context, input domain.EventInput, source string) (eventID string, status string, err error)
	// IngestBatch ingests multiple events, returning per-item results.
	IngestBatch(ctx context.Context, inputs []domain.EventInput, source string) ([]domain.BatchItemResult, error)
	// Backfill inserts events directly into the store, bypassing the queue,
	// and invalidates stale usage aggregates for affected periods.
	Backfill(ctx context.Context, inputs []domain.EventInput) ([]domain.BatchItemResult, error)
	// List returns a cursor-paginated page of events matching the filter.
	List(ctx context.Context, f ListFilter) (domain.CursorPage[domain.Event], error)
	// Histogram returns time-bucketed event counts and values for the given window.
	// granularity must be one of "day", "week", "month" (validated before calling).
	// metricKey and outcomeType are optional; empty string means no filter.
	Histogram(ctx context.Context, from, to time.Time, granularity, customerID, metricKey, outcomeType string) (domain.HistogramResponse, error)
}
