// Package projects manages project lifecycle.
package projects

import (
	"context"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// ProjectRepository defines data-access operations for the projects domain.
type ProjectRepository interface {
	// Insert persists a new project row.
	Insert(ctx context.Context, p domain.Project) error
	// List returns all projects ordered by created_at DESC.
	List(ctx context.Context) ([]domain.Project, error)
	// Get fetches a single project by ID. Returns (nil, nil) when not found.
	Get(ctx context.Context, id string) (*domain.Project, error)
	// Update applies name/description/status changes and returns the updated row.
	Update(ctx context.Context, id string, patch domain.ProjectPatch) (*domain.Project, error)
	// Archive sets status = 'archived'. Returns false when not found.
	Archive(ctx context.Context, id string) (found bool, err error)
}
