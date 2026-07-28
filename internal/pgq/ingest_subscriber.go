package pgq

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/events"
	"github.com/abaxus/abaxus-api/internal/observability"
	"github.com/abaxus/abaxus-api/internal/queue"
	"github.com/rs/zerolog"
)

const (
	// ingestMaxRetries is the number of extra attempts for transient failures
	// before a message is forwarded to the DLQ.
	ingestMaxRetries = 3
	// ingestRetryDelay is the fixed pause between transient-error retries.
	ingestRetryDelay = 100 * time.Millisecond
)

// IngestSubscriberWorker drives an external ingest Subscriber, deserialising
// each message as domain.EventInput and passing it through the standard
// EventService.Ingest() pipeline (validation, deduplication, enqueue).
//
// This gives the same guarantees as the REST ingest endpoint: idempotency keys
// are checked, events are written to the processing queue, and aggregation runs
// via the existing pgq.Worker — without any special-casing.
type IngestSubscriberWorker struct {
	sub     queue.Subscriber
	svc     events.EventService
	metrics *observability.Metrics
	log     zerolog.Logger
}

// NewIngestSubscriberWorker creates a worker from the application container.
func NewIngestSubscriberWorker(app *container.App) *IngestSubscriberWorker {
	repo := events.NewRepository(app.EventStore, app.Queue, app.DB)
	return &IngestSubscriberWorker{
		sub:     app.IngestSubscriber,
		svc:     events.NewEventService(repo, app.Metrics),
		metrics: app.Metrics,
		log:     app.Log,
	}
}

// Start blocks until ctx is cancelled, consuming messages from the subscriber.
func (w *IngestSubscriberWorker) Start(ctx context.Context) {
	w.log.Info().Msg("ingest subscriber worker started")
	if err := w.sub.Subscribe(ctx, w.handle); err != nil && ctx.Err() == nil {
		w.log.Error().Err(err).Msg("ingest subscriber exited unexpectedly")
	}
	w.log.Info().Msg("ingest subscriber worker stopped")
}

// handle processes a single ingest message.
//
// Error taxonomy:
//   - JSON parse failure → permanent; DLQ immediately (no retry).
//   - domain.APIError with code VALIDATION_ERROR → permanent; DLQ immediately.
//   - Any other error → transient; retried up to ingestMaxRetries times before DLQ.
//
// Returning a non-nil error instructs the Subscriber to route the message to
// the DLQ and commit the offset. Returning nil acknowledges the message.
func (w *IngestSubscriberWorker) handle(ctx context.Context, msg queue.IngestMessage) error {
	var input domain.EventInput
	if err := json.Unmarshal(msg.Payload, &input); err != nil {
		w.log.Warn().Err(err).Str("msg_id", msg.ID).
			Msg("ingest: invalid JSON — routing to DLQ")
		return err // permanent; no retry
	}

	var (
		eventID      string
		ingestStatus string
		ingestErr    error
	)

	for attempt := range ingestMaxRetries + 1 {
		eventID, ingestStatus, ingestErr = w.svc.Ingest(ctx, input, events.SourceKafka)
		if ingestErr == nil {
			break
		}

		// Permanent failure — validation errors will never succeed on retry.
		var apiErr *domain.APIError
		if errors.As(ingestErr, &apiErr) && apiErr.Code == "VALIDATION_ERROR" {
			w.log.Warn().Err(ingestErr).
				Str("msg_id", msg.ID).
				Str("subject", input.Subject).
				Str("type", input.Type).
				Msg("ingest: validation error — routing to DLQ")
			return ingestErr
		}

		// Transient failure — log and back off before retrying.
		if attempt < ingestMaxRetries {
			w.log.Warn().Err(ingestErr).
				Str("msg_id", msg.ID).
				Int("attempt", attempt+1).
				Msg("ingest: transient error — retrying")
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(ingestRetryDelay):
			}
		}
	}

	if ingestErr != nil {
		w.log.Error().Err(ingestErr).
			Str("msg_id", msg.ID).
			Str("subject", input.Subject).
			Str("type", input.Type).
			Int("attempts", ingestMaxRetries+1).
			Msg("ingest: all retries exhausted — routing to DLQ")
		return ingestErr
	}

	switch ingestStatus {
	case events.StatusIdempotent:
		w.log.Debug().Str("event_id", eventID).Str("msg_id", msg.ID).
			Msg("ingest: duplicate event deduplicated")
	case events.StatusQuarantined:
		w.log.Debug().Str("event_id", eventID).Str("msg_id", msg.ID).
			Msg("ingest: event quarantined (late-event policy)")
	default:
		w.log.Debug().Str("event_id", eventID).Str("msg_id", msg.ID).
			Msg("ingest: event accepted")
	}

	return nil
}
