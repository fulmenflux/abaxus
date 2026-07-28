package webhooks

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// Writer is the app-wide side-effect dispatcher for outbound events —
// container.App.Webhooks, mirroring audit.Writer's role for the audit trail.
// Unlike audit.Writer it does no in-process batching: Publish is a single
// INSERT...SELECT fan-out, cheap enough to run synchronously on the calling
// goroutine. The actual HTTP delivery (with retry/backoff) happens later,
// out-of-band, in DeliveryWorker.
type Writer struct {
	repo WebhookRepository
	log  zerolog.Logger
}

// New creates a Writer backed by PostgreSQL.
func New(db *pgxpool.Pool, log zerolog.Logger) *Writer {
	return &Writer{repo: NewPostgresRepository(db), log: log}
}

// Publish fans payload out to every active subscription in projectID whose
// event_types matches eventType (or "*"). A nil receiver is a no-op, matching
// audit.Writer.LogAs so callers don't need a nil check in tests that don't
// wire webhooks.
func (w *Writer) Publish(ctx context.Context, projectID, eventType string, payload any) error {
	if w == nil {
		return nil
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if _, err := w.repo.EnqueueDeliveries(ctx, projectID, eventType, body); err != nil {
		w.log.Error().Err(err).Str("event_type", eventType).Msg("webhook enqueue failed")
		return err
	}
	return nil
}
