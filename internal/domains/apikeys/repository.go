package apikeys

import (
	"context"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// APIKeyRepository defines data access for the apikeys domain.
type APIKeyRepository interface {
	// Insert persists a new API key row scoped to the given project.
	Insert(ctx context.Context, id, name, prefix, hash, keyType, projectID string) error
	// List returns API keys for the given project (all projects when projectID is "").
	List(ctx context.Context, projectID string) ([]domain.APIKey, error)
}
