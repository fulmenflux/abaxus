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
// each message as domain.EventInput and passing each batch through the
// standard EventService.IngestBatch() pipeline (validation, deduplication,
// enqueue).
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
	return &IngestSubscriberWorker{
		sub:     app.IngestSubscriber,
		svc:     events.NewService(app),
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

// handle processes a batch of ingest messages with one IngestBatch call and
// returns one error per message.
//
// Error taxonomy, per message, as when messages were handled one by one:
//   - JSON parse failure → permanent; DLQ immediately (no retry).
//   - domain.APIError with code VALIDATION_ERROR → permanent; DLQ immediately.
//   - Any other error → transient; retried up to ingestMaxRetries times before
//     DLQ. Only the messages that failed are submitted again.
//
// A nil error acknowledges the message. The batch keeps the order of the
// topic, so seq and the first-occurrence rule follow it as before.
func (w *IngestSubscriberWorker) handle(ctx context.Context, msgs []queue.IngestMessage) []error {
	errs := make([]error, len(msgs))
	inputs := make([]domain.EventInput, 0, len(msgs))
	pending := make([]int, 0, len(msgs)) // inputs[k] came from msgs[pending[k]]
	for i, msg := range msgs {
		var input domain.EventInput
		if err := json.Unmarshal(msg.Payload, &input); err != nil {
			w.log.Warn().Err(err).Str("msg_id", msg.ID).
				Msg("ingest: invalid JSON — routing to DLQ")
			errs[i] = err // permanent; no retry
			continue
		}
		inputs = append(inputs, input)
		pending = append(pending, i)
	}

	for attempt := 0; len(inputs) > 0; attempt++ {
		results, err := w.svc.IngestBatch(ctx, inputs)
		if err != nil || len(results) != len(inputs) {
			if err == nil {
				err = errors.New("ingest: result count does not match the batch")
			}
			results = make([]domain.BatchItemResult, len(inputs))
			for k := range results {
				results[k] = domain.BatchItemResult{Index: k, Error: &domain.APIError{Code: "INTERNAL_ERROR", Message: err.Error()}}
			}
		}

		var retryIn []domain.EventInput
		var retryAt []int
		for k, r := range results {
			i, in := pending[k], inputs[k]
			if r.Error == nil {
				w.logOutcome(r, msgs[i].ID)
				continue
			}
			if r.Error.Code == "VALIDATION_ERROR" {
				w.log.Warn().Err(r.Error).Str("msg_id", msgs[i].ID).
					Str("subject", in.Subject).Str("type", in.Type).
					Msg("ingest: validation error — routing to DLQ")
				errs[i] = r.Error
				continue
			}
			if attempt == ingestMaxRetries {
				w.log.Error().Err(r.Error).Str("msg_id", msgs[i].ID).
					Str("subject", in.Subject).Str("type", in.Type).
					Int("attempts", ingestMaxRetries+1).
					Msg("ingest: all retries exhausted — routing to DLQ")
				errs[i] = r.Error
				continue
			}
			retryIn = append(retryIn, in)
			retryAt = append(retryAt, i)
		}
		if len(retryIn) == 0 {
			break
		}
		w.log.Warn().Int("messages", len(retryIn)).Int("attempt", attempt+1).
			Msg("ingest: transient errors — retrying")
		select {
		case <-ctx.Done():
			for _, i := range retryAt {
				errs[i] = ctx.Err()
			}
			return errs
		case <-time.After(ingestRetryDelay):
		}
		inputs, pending = retryIn, retryAt
	}
	return errs
}

func (w *IngestSubscriberWorker) logOutcome(r domain.BatchItemResult, msgID string) {
	switch {
	case r.Idempotent:
		w.log.Debug().Str("event_id", r.EventID).Str("msg_id", msgID).
			Msg("ingest: duplicate event deduplicated")
	case r.Quarantined:
		w.log.Debug().Str("event_id", r.EventID).Str("msg_id", msgID).
			Msg("ingest: event quarantined (late-event policy)")
	default:
		w.log.Debug().Str("event_id", r.EventID).Str("msg_id", msgID).
			Msg("ingest: event accepted")
	}
}
