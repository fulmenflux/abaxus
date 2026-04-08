package metrics

import (
	"context"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// MetricRepository defines data access for the metrics domain.
type MetricRepository interface {
	// Insert persists a new metric row.
	Insert(ctx context.Context, m domain.Metric) error
	// List returns metrics, optionally filtering to active-only.
	List(ctx context.Context, activeOnly bool) ([]domain.Metric, error)
	// UpdateDisplayName sets the display_name on a metric.
	UpdateDisplayName(ctx context.Context, key, displayName string) error
	// UpdateFilterableProps sets the filterable_props on a metric.
	UpdateFilterableProps(ctx context.Context, key string, props []string) error
	// Deactivate soft-deletes the metric. Returns false when not found or already inactive.
	Deactivate(ctx context.Context, key string) (bool, error)
}