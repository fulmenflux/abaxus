package events

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// EventService defines business operations for the events domain.
type EventService interface {
	// Ingest validates, deduplicates, and enqueues a single event.
	// Returns the event ID and whether the event was a duplicate.
	Ingest(ctx context.Context, input domain.EventInput) (eventID string, idempotent bool, err error)
	// IngestBatch ingests multiple events, returning per-item results.
	IngestBatch(ctx context.Context, inputs []domain.EventInput) ([]domain.BatchItemResult, error)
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