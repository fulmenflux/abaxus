// Package pgq implements the event processing worker.
// It consumes messages from a queue.Queue (Postgres or Kafka), runs the
// aggregation pipeline, and updates the usage_aggregates materialised view.
package pgq

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/abaxus/abaxus-api/internal/observability"
	"github.com/abaxus/abaxus-api/internal/queue"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// partitionLookaheadMonths is how far ahead of "now" the cleanup worker
// keeps monthly events partitions created (ADR-008), so ingest never blocks
// waiting on a missing partition.
const partitionLookaheadMonths = 2

// Worker consumes from a Queue and writes aggregated results via an EventStore.
//
// When the queue and the store share a database (Postgres queue, Postgres or
// Timescale store) it runs the atomic path: claim a batch, store its events,
// fold them into the aggregates and remove them from the queue in ONE
// transaction. Anything that fails rolls the whole batch back, so an event is
// never stored without being counted nor counted twice. Kafka or ClickHouse
// deployments use the older per-message path (see processLegacy).
type Worker struct {
	queue   queue.Queue
	store   eventstore.EventStore
	db      *pgxpool.Pool
	log     zerolog.Logger
	metrics *observability.Metrics
	cfg     *config.Config
}

// New creates a Worker from the application container.
func New(app *container.App) *Worker {
	return &Worker{
		queue:   app.Queue,
		store:   app.EventStore,
		db:      app.DB,
		log:     app.Log,
		metrics: app.Metrics,
		cfg:     app.Cfg,
	}
}

// atomic reports whether the single-transaction path is available.
func (w *Worker) atomic() (queue.TxConsumer, eventstore.BatchWriter, bool) {
	tc, ok1 := w.queue.(queue.TxConsumer)
	bw, ok2 := w.store.(eventstore.BatchWriter)
	return tc, bw, ok1 && ok2
}

// Start polls the queue on every QueuePollInterval tick until ctx is cancelled.
func (w *Worker) Start(ctx context.Context, workerID string) {
	_, _, atomic := w.atomic()
	w.log.Info().Str("worker_id", workerID).Bool("atomic", atomic).Msg("queue worker started")
	ticker := time.NewTicker(config.QueuePollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			w.log.Info().Str("worker_id", workerID).Msg("queue worker stopped")
			return
		case <-ticker.C:
			for {
				var n int
				if atomic {
					n = w.processAtomic(ctx)
				} else {
					n = w.processLegacy(ctx, workerID)
				}
				if n == 0 {
					break
				}
				w.log.Debug().Int("processed", n).Str("worker_id", workerID).Msg("queue batch processed")
			}
		}
	}
}

// SampleQueueDepth sets the queue-depth gauge every interval until ctx ends.
// Run one per process. The count is a scan of the pending rows; the workers
// used to run it after every pass, several times a second each, which during
// a backlog (when the queue is long) added a scan of the whole backlog per
// pass (audit R-04). The gauge is now at most one interval old.
func (w *Worker) SampleQueueDepth(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		w.metrics.QueueDepth.Set(float64(w.store.QueueDepth(ctx)))
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// isRetryable reports PostgreSQL errors that mean "try the same work again":
// a detected deadlock (40P01) or a serialisation failure (40001).
func isRetryable(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "40P01" || pgErr.Code == "40001"
	}
	return false
}

// retryJitter spreads retries so two workers that just deadlocked do not
// collide again at the same instant.
func retryJitter() time.Duration {
	return time.Duration(5+rand.IntN(25)) * time.Millisecond
}

// retryPause stops a failing worker from spinning on a database that is down.
const retryPause = 200 * time.Millisecond

// processAtomic drains the queue one transaction at a time and returns the
// events processed in this call (0 when the queue is empty or ctx is done).
//
// A batch that fails (a poison message, a constraint violation) is retried in
// single-message mode so the bad message can be isolated: its failures are
// counted, and after WorkerMaxAttempts it is parked as dead and reported
// rather than blocking, or silently losing, the events behind it.
func (w *Worker) processAtomic(ctx context.Context) int {
	tc, bw, _ := w.atomic()
	batch := w.cfg.Events.WorkerBatchSize
	if batch <= 0 {
		batch = config.DefaultWorkerBatchSize
	}
	maxAttempts := w.cfg.Events.WorkerMaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = config.DefaultWorkerMaxAttempts
	}

	total := 0
	single := false
	for ctx.Err() == nil {
		size := batch
		if single {
			size = 1
		}
		var claimed []queue.Message
		n, err := tc.ConsumeTx(ctx, size, func(ctx context.Context, tx pgx.Tx, msgs []queue.Message) ([]string, error) {
			claimed = msgs
			return w.storeBatch(ctx, tx, bw, msgs)
		})
		if err != nil {
			w.log.Error().Err(err).Int("claimed", len(claimed)).Msg("queue batch failed; rolled back")
			switch {
			case isRetryable(err): // deadlock or serialisation failure: nobody is at fault
				select {
				case <-ctx.Done():
					return total
				case <-time.After(retryJitter()):
				}
			case len(claimed) == 0: // infrastructure error: nothing to blame
				select {
				case <-ctx.Done():
				case <-time.After(retryPause):
				}
				return total
			case len(claimed) == 1:
				ids := []string{claimed[0].ID}
				dead, ferr := tc.RecordFailure(ctx, ids, err.Error(), maxAttempts)
				if ferr != nil {
					w.log.Error().Err(ferr).Msg("record queue failure")
				}
				if dead > 0 {
					w.log.Error().Str("message", claimed[0].ID).Str("event_id", claimed[0].EventID).
						Msg("event marked dead after repeated failures; usage NOT counted until it is fixed and requeued")
				}
			default:
				single = true // isolate the offender
			}
			continue
		}
		if n == 0 {
			break
		}
		total += n
		single = false
	}
	return total
}

// storeBatch is the body of the atomic transaction: decode, write, count.
func (w *Worker) storeBatch(ctx context.Context, tx pgx.Tx, bw eventstore.BatchWriter, msgs []queue.Message) ([]string, error) {
	evts := make([]domain.Event, 0, len(msgs))
	var retain []string
	for _, m := range msgs {
		var evt domain.Event
		if err := json.Unmarshal(m.Payload, &evt); err != nil {
			// Permanent: park it as dead inside this transaction and keep going.
			if _, uerr := tx.Exec(ctx,
				`UPDATE event_queue SET status = 'dead', attempts = attempts + 1, last_error = $2 WHERE id = $1`,
				m.ID, "undecodable payload: "+err.Error()); uerr != nil {
				return nil, uerr
			}
			w.log.Error().Err(err).Str("message", m.ID).Msg("undecodable queue payload; marked dead")
			retain = append(retain, m.ID)
			continue
		}
		evts = append(evts, evt)
	}
	res, err := bw.WriteBatch(ctx, tx, evts, eventstore.WriteLive)
	if err != nil {
		return nil, err
	}
	if res.Duplicates > 0 {
		w.metrics.EventsDeduped.Add(float64(res.Duplicates))
	}
	if len(res.Conflicts) > 0 {
		w.log.Warn().Int("conflicts", len(res.Conflicts)).Msg("events reused an id with different content; recorded in ingest_anomalies")
	}
	return retain, nil
}

// processLegacy is the per-message path for queues or stores that cannot join
// a Postgres transaction (Kafka, ClickHouse). It keeps the older semantics:
// the event insert and the aggregate update are separate statements, so a
// failure between them is possible. It now surfaces those failures instead of
// discarding them; POST /v1/usage/verify detects any resulting drift.
func (w *Worker) processLegacy(ctx context.Context, workerID string) int {
	msgs, err := w.queue.ConsumeBatch(ctx, workerID, config.QueueBatchSize)
	if err != nil || len(msgs) == 0 {
		return 0
	}

	processed := 0
	for _, msg := range msgs {
		var evt domain.Event
		if err := json.Unmarshal(msg.Payload, &evt); err != nil {
			w.log.Error().Err(err).Str("message", msg.ID).Msg("undecodable queue payload")
			_ = w.queue.Nack(ctx, msg.ID)
			continue
		}

		inserted, err := w.store.Ingest(ctx, evt)
		if err != nil {
			w.log.Error().Err(err).Str("event_id", evt.ID).Msg("event insert failed")
			_ = w.queue.Nack(ctx, msg.ID)
			continue
		}
		if inserted {
			start := eventstore.PeriodStart(evt)
			if err := w.store.UpsertAggregate(ctx, evt, start, start.AddDate(0, 1, 0)); err != nil {
				w.log.Error().Err(err).Str("event_id", evt.ID).
					Msg("aggregate update failed after insert; run /v1/usage/verify to detect drift")
			}
		}
		if err := w.queue.Ack(ctx, msg.ID); err != nil {
			w.log.Error().Err(err).Str("message", msg.ID).Msg("queue ack failed")
		}
		processed++
	}

	return processed
}

// StartCleanup periodically:
//  1. Deletes expired idempotency keys.
//  2. Resets messages stuck in 'processing' (crash recovery; no-op for Kafka).
//  3. Removes old completed/failed queue records (no-op for Kafka).
//  4. Rolls forward events' monthly partitions (ADR-008) so ingest never
//     blocks on a missing partition, and drops partitions older than
//     Events.RetentionMonths (0 = retain forever).
func (w *Worker) StartCleanup(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Hour)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Keys are kept for the idempotency horizon, not a short window: a
			// retry or replay inside the horizon must always be recognised.
			// Older events are quarantined at ingest, which keeps dedup safe
			// after the key is gone.
			horizon := w.cfg.Events.IdempotencyHorizonDays
			if horizon <= 0 {
				horizon = config.DefaultIdempotencyHorizonDays
			}
			cutoff := time.Now().Add(-time.Duration(horizon) * 24 * time.Hour)

			deleted, err := w.store.DeleteExpiredIdempotencyKeys(ctx, cutoff)
			if err != nil {
				w.log.Error().Err(err).Msg("idempotency keys cleanup failed")
			}
			w.log.Debug().Int64("deleted", deleted).Msg("idempotency keys cleanup")

			_ = w.queue.ResetStale(ctx, time.Now().Add(-config.QueueClaimDuration))
			// Completed and failed queue rows are short-lived bookkeeping; keep a day.
			_ = w.queue.Cleanup(ctx, time.Now().Add(-24*time.Hour))

			if w.db != nil {
				if err := ensureFuturePartitions(ctx, w.db, partitionLookaheadMonths); err != nil {
					w.log.Error().Err(err).Msg("ensure future events partitions failed")
				}
				dropped, err := dropExpiredPartitions(ctx, w.db, w.cfg.Events.RetentionMonths)
				if err != nil {
					w.log.Error().Err(err).Msg("drop expired events partitions failed")
				} else if len(dropped) > 0 {
					w.log.Info().Strs("partitions", dropped).Msg("dropped expired events partitions")
				}
			}
		}
	}
}
