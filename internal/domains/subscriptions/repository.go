package subscriptions

import (
	"context"
	"encoding/json"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// SubscriptionRepository defines data access for the subscriptions domain.
type SubscriptionRepository interface {
	// ── Subscriptions ────────────────────────────────────────────────────────

	// Insert persists a new subscription row.
	Insert(ctx context.Context, sub domain.Subscription) error
	// GetByID returns the subscription. Returns pgx.ErrNoRows when not found.
	GetByID(ctx context.Context, id string) (domain.Subscription, error)
	// List returns subscriptions, optionally filtered by customerID.
	List(ctx context.Context, customerID string) ([]domain.Subscription, error)
	// Update applies partial changes and returns the updated subscription.
	Update(ctx context.Context, id string, fields SubscriptionUpdateFields) (domain.Subscription, error)
	// ExistsDuplicate returns true when another active subscription for the same
	// customer+plan already exists in the same billing month (excludeID is the
	// subscription being updated, pass "" for new subscriptions).
	ExistsDuplicate(ctx context.Context, customerID, planID, excludeID string, startDate time.Time) (bool, error)

	// ── Plan version helpers ─────────────────────────────────────────────────

	// GetLatestPlanVersion returns the version string of the most recent price plan.
	// Returns pgx.ErrNoRows when the plan ID is unknown.
	GetLatestPlanVersion(ctx context.Context, planID string) (string, error)
	// PlanVersionExists returns true when the planID+version row exists.
	PlanVersionExists(ctx context.Context, planID, version string) (bool, error)
	// GetPlanVersionDeprecatedAt returns the deprecated_at pointer for the given
	// planID+version. Returns pgx.ErrNoRows when the version is not found.
	GetPlanVersionDeprecatedAt(ctx context.Context, planID, version string) (*time.Time, error)

	// ── Amendments ───────────────────────────────────────────────────────────

	// InsertAmendment persists a new amendment row.
	InsertAmendment(ctx context.Context, amd domain.SubscriptionAmendment) error
	// ListAmendments returns all amendments for a subscription.
	ListAmendments(ctx context.Context, subID string) ([]domain.SubscriptionAmendment, error)
	// GetAmendmentStatus returns the status of a specific amendment.
	// Returns pgx.ErrNoRows when not found.
	GetAmendmentStatus(ctx context.Context, amdID, subID string) (string, error)
	// CancelAmendment marks a scheduled amendment as cancelled.
	CancelAmendment(ctx context.Context, amdID string) error
	// GetDueAmendments fetches up to limit scheduled amendments whose effective_at
	// has passed, locking rows (SKIP LOCKED) so concurrent workers don't collide.
	GetDueAmendments(ctx context.Context, limit int) ([]DueAmendmentRow, error)
	// ApplyAmendment applies the amendment to the subscription inside a transaction:
	// updates the subscription row according to amdType+payload and marks the
	// amendment as applied.
	ApplyAmendment(ctx context.Context, row DueAmendmentRow) error
}

// SubscriptionUpdateFields carries the optional fields that may be patched on a subscription.
type SubscriptionUpdateFields struct {
	CustomerID  *string
	PlanID      *string
	PlanVersion *string
	StartDate   *time.Time
	Status      *string
}

// DueAmendmentRow holds the minimal fields needed to apply an amendment.
type DueAmendmentRow struct {
	ID      string
	SubID   string
	Type    string
	Payload json.RawMessage
}
