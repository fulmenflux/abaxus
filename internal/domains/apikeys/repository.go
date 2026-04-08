package apikeys

import (
	"context"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// APIKeyRepository defines data access for the apikeys domain.
type APIKeyRepository interface {
	// Insert persists a new API key row.
	Insert(ctx context.Context, id, name, prefix, hash, keyType string) error
	// List returns all API keys ordered by created_at DESC.
	List(ctx context.Context) ([]domain.APIKey, error)
}