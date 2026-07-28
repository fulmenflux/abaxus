// Package pgq implements the event processing worker.
// It consumes messages from a queue.Queue (Postgres or Kafka), runs the
// aggregation pipeline, and updates the usage_aggregates materialised view.
package pgq

import (
	"context"
	"encoding/json"
	"time"

	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/abaxus/abaxus-api/internal/observability"
	"github.com/abaxus/abaxus-api/internal/queue"
	"github.com/rs/zerolog"
)

// Worker consumes from a Queue and writes aggregated results via an EventStore.
type Worker struct {
	queue   queue.Queue
	store   eventstore.EventStore
	log     zerolog.Logger
	metrics *observability.Metrics
	cfg     *config.Config
}

// New creates a Worker from the application container.
func New(app *container.App) *Worker {
	return &Worker{
		queue:   app.Queue,
		store:   app.EventStore,
		log:     app.Log,
		metrics: app.Metrics,
		cfg:     app.Cfg,
	}
}

// Start polls the queue on every QueuePollInterval tick until ctx is cancelled.
func (w *Worker) Start(ctx context.Context, workerID string) {
	w.log.Info().Str("worker_id", workerID).Msg("queue worker started")
	ticker := time.NewTicker(config.QueuePollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			w.log.Info().Str("worker_id", workerID).Msg("queue worker stopped")
			return
		case <-ticker.C:
			for {
				n := w.processBatch(ctx, workerID)
				if n == 0 {
					break
				}
				w.log.Debug().Int("processed", n).Str("worker_id", workerID).Msg("queue batch processed")
			}
		}
	}
}

func (w *Worker) processBatch(ctx context.Context, workerID string) int {
	msgs, err := w.queue.ConsumeBatch(ctx, workerID, config.QueueBatchSize)
	if err != nil || len(msgs) == 0 {
		return 0
	}

	processed := 0
	for _, msg := range msgs {
		var evt domain.Event
		if err := json.Unmarshal(msg.Payload, &evt); err != nil {
			_ = w.queue.Nack(ctx, msg.ID)
			continue
		}

		inserted, err := w.store.Ingest(ctx, evt)
		if err != nil {
			_ = w.queue.Nack(ctx, msg.ID)
			continue
		}

		// Only update the materialised aggregate when the event was actually
		// inserted. If Ingest hit ON CONFLICT DO NOTHING (duplicate idempotency
		// key), inserted=false — skip to avoid double-counting usage.
		if inserted {
			periodStart := time.Date(evt.Time.Year(), evt.Time.Month(), 1, 0, 0, 0, 0, time.UTC)
			// route_to_next_period (ADR-002) reassigns which period this event
			// aggregates into, without rewriting the stored event_time itself.
			if evt.AggregationPeriodOverride != nil {
				periodStart = *evt.AggregationPeriodOverride
			}
			periodEnd := periodStart.AddDate(0, 1, 0)
			_ = w.store.UpsertAggregate(ctx, evt, periodStart, periodEnd)
		}

		_ = w.queue.Ack(ctx, msg.ID)
		processed++
	}

	w.metrics.QueueDepth.Set(float64(w.store.QueueDepth(ctx)))
	return processed
}

// StartCleanup periodically:
//  1. Deletes expired idempotency keys.
//  2. Resets messages stuck in 'processing' (crash recovery; no-op for Kafka).
//  3. Removes old completed/failed queue records (no-op for Kafka).
func (w *Worker) StartCleanup(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Hour)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cutoff := time.Now().Add(-time.Duration(w.cfg.Events.DedupWindowHours) * time.Hour)

			deleted, _ := w.store.DeleteExpiredIdempotencyKeys(ctx, cutoff)
			w.log.Debug().Int64("deleted", deleted).Msg("idempotency keys cleanup")

			_ = w.queue.ResetStale(ctx, time.Now().Add(-config.QueueClaimDuration))
			_ = w.queue.Cleanup(ctx, cutoff)
		}
	}
}
