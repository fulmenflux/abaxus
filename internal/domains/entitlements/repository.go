package entitlements

import (
	"context"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// EntitlementRepository defines data access for the entitlements domain.
type EntitlementRepository interface {
	// ListActiveSubscriptions returns active subscriptions (id, plan_id, plan_version)
	// for a customer, ordered by created_at ASC.
	ListActiveSubscriptions(ctx context.Context, customerID string) ([]ActiveSubscriptionRow, error)
	// ListDefinitionsForPlans loads entitlement_definitions for all given (planID, planVersion) pairs.
	ListDefinitionsForPlans(ctx context.Context, plans []PlanKey) ([]domain.EntitlementDefinition, error)
	// ListDefinitionsForCustomer loads the entitlement_definitions of the plan
	// versions of the customer's active subscriptions in one statement: what
	// ListActiveSubscriptions then ListDefinitionsForPlans return. A plan
	// version held by several subscriptions contributes its definitions once.
	ListDefinitionsForCustomer(ctx context.Context, customerID string) ([]domain.EntitlementDefinition, error)
	// SumCurrentUsage returns the SUM(agg_value) from usage_aggregates for a customer+metric
	// within the current calendar month.
	SumCurrentUsage(ctx context.Context, customerID, metricKey string) (float64, error)
}

// ActiveSubscriptionRow holds the subset of subscription fields needed for entitlement resolution.
type ActiveSubscriptionRow struct {
	ID          string
	PlanID      string
	PlanVersion string
}

// PlanKey is a (planID, planVersion) pair used for batch loading entitlement definitions.
type PlanKey struct {
	PlanID      string
	PlanVersion string
}
