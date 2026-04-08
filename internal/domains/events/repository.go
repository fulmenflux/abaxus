package events

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// EventRepository defines data access operations for the events domain.
// The Postgres implementation lives in repository_postgres.go. Future
// back-ends (ClickHouse for hot-path ingestion, TimescaleDB for time-series
// analytics) implement this same interface without touching handler or service code.
type EventRepository interface {
	// CheckIdempotency returns (true, existingID, nil) if the key was seen before.
	CheckIdempotency(ctx context.Context, key string) (isDup bool, existingID string, err error)
	// StoreIdempotencyKey persists a key → eventID mapping.
	StoreIdempotencyKey(ctx context.Context, key, eventID string) error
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
}

// ListFilter holds query parameters for event listing.
type ListFilter struct {
	CustomerID    string
	MetricKey     string
	Cursor        string
	TimestampFrom *time.Time
	TimestampTo   *time.Time
	Limit         int
}

// HistogramFilter holds query parameters for histogram queries.
type HistogramFilter struct {
	From        time.Time
	To          time.Time
	Granularity string // pre-validated: "day" | "week" | "month"
	CustomerID  string
}