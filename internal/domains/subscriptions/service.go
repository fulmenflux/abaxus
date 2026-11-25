package subscriptions

import (
	"context"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// SubscriptionService defines business operations for the subscriptions domain.
type SubscriptionService interface {
	// Create validates input, resolves the plan version, checks for duplicates,
	// and persists the subscription.
	Create(ctx context.Context, input domain.SubscriptionInput) (domain.Subscription, error)
	// List returns subscriptions, optionally filtered by customer_id.
	List(ctx context.Context, customerID string) ([]domain.Subscription, error)
	// Update validates status transitions, duplicate constraints, and applies the patch.
	Update(ctx context.Context, id string, patch domain.SubscriptionPatch) (domain.Subscription, error)

	// CreateAmendment validates and schedules an amendment on the subscription.
	CreateAmendment(ctx context.Context, subID string, input domain.AmendmentInput) (domain.SubscriptionAmendment, error)
	// ListAmendments returns all amendments for a subscription.
	ListAmendments(ctx context.Context, subID string) ([]domain.SubscriptionAmendment, error)
	// CancelAmendment cancels a scheduled amendment.
	CancelAmendment(ctx context.Context, subID, amdID string) error

	// ProcessAmendments fetches and applies all due amendments. Called by the background worker.
	ProcessAmendments(ctx context.Context) error
}
