// Package webhooks implements outbound event delivery: subscription CRUD,
// fan-out enqueue (Writer.Publish), and at-least-once delivery with
// exponential backoff and a dead-letter terminal state (DeliveryWorker).
package webhooks

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// WebhookRepository defines data access for the webhooks domain.
type WebhookRepository interface {
	// InsertSubscription persists a new subscription. secretEnc is the
	// AES-256-GCM encrypted signing secret (internal/encryption).
	InsertSubscription(ctx context.Context, projectID string, sub domain.WebhookSubscription, secretEnc string) error
	// ListSubscriptions returns subscriptions for the caller's project.
	ListSubscriptions(ctx context.Context, projectID string) ([]domain.WebhookSubscription, error)
	// DeleteSubscription removes a subscription. Returns false when not found.
	DeleteSubscription(ctx context.Context, projectID, id string) (bool, error)
	// ListDeliveries returns the most recent delivery attempts for a subscription.
	ListDeliveries(ctx context.Context, subscriptionID string, limit int) ([]domain.WebhookDelivery, error)

	// EnqueueDeliveries fans payload out to every active subscription in
	// projectID whose event_types contains eventType or "*", inserting one
	// webhook_deliveries row per match. Returns the number enqueued.
	EnqueueDeliveries(ctx context.Context, projectID, eventType string, payload []byte) (int64, error)

	// ClaimDueDeliveries claims up to n pending, due deliveries (SKIP LOCKED,
	// mirroring queue.Queue's claim pattern) and returns them joined with
	// their subscription's URL and encrypted secret.
	ClaimDueDeliveries(ctx context.Context, n int) ([]DeliveryClaim, error)
	// MarkDelivered marks a claimed delivery as successfully delivered.
	MarkDelivered(ctx context.Context, id int64) error
	// MarkFailed records a failed attempt. When deadLetter is true the
	// delivery moves to its terminal 'dead_letter' state instead of being
	// retried at nextAttemptAt.
	MarkFailed(ctx context.Context, id int64, nextAttemptAt time.Time, lastErr string, deadLetter bool) error
}

// DeliveryClaim is one claimed delivery, joined with its subscription's
// delivery target and signing secret.
type DeliveryClaim struct {
	ID             int64
	SubscriptionID string
	URL            string
	SecretEnc      string
	EventType      string
	Payload        []byte
	AttemptCount   int
	MaxAttempts    int
}
