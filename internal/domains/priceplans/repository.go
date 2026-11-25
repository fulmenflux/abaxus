package priceplans

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// PricePlanRepository defines data access for the priceplans domain.
type PricePlanRepository interface {
	// Insert persists a new price plan version and its entitlement definitions in a single transaction.
	Insert(ctx context.Context, plan domain.PricePlan, rawBody []byte) error
	// ListLatest returns the latest version of each plan (DISTINCT ON id).
	ListLatest(ctx context.Context) ([]domain.PricePlan, error)
	// ListVersions returns all versions of a plan ordered by created_at DESC.
	ListVersions(ctx context.Context, planID string) ([]domain.PricePlan, error)
	// Exists returns true when the (planID, version) row exists.
	Exists(ctx context.Context, planID, version string) (bool, error)
	// CountActiveSubscriptions returns the number of active subscriptions on a plan version.
	CountActiveSubscriptions(ctx context.Context, planID, version string) (int, error)
	// Deprecate stamps deprecated_at on a plan version and returns the updated row.
	Deprecate(ctx context.Context, planID, version string, at time.Time) (domain.PricePlan, error)
	// ListEntitlements returns entitlement definitions for a plan version.
	ListEntitlements(ctx context.Context, planID, version string) ([]domain.EntitlementDefinition, error)
}
