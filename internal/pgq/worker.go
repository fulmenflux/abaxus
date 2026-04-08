// Package pgq implements a PostgreSQL-backed SKIP LOCKED queue worker.
package pgq

import (
	"context"
	"encoding/json"
	"time"

	"github.com/abaxus/abaxus-api/internal/aggregation"
	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/observability"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// Worker consumes from event_queue using SKIP LOCKED and writes to the events table.
type Worker struct {
	db      *pgxpool.Pool
	log     zerolog.Logger
	metrics *observability.Metrics
	cfg     *config.Config
}

// New creates a Worker from the application container.
func New(app *container.App) *Worker {
	return &Worker{
		db:      app.DB,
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
			// Drain all available work before waiting for the next tick.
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
	tx, err := w.db.Begin(ctx)
	if err != nil {
		return 0
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx,
		`UPDATE event_queue
		 SET status = 'processing', claimed_at = NOW(), worker_id = $1
		 WHERE id IN (
		     SELECT id FROM event_queue
		     WHERE status = 'pending'
		     ORDER BY id
		     LIMIT $2
		     FOR UPDATE SKIP LOCKED
		 )
		 RETURNING id, event_id, payload`,
		workerID, config.QueueBatchSize,
	)
	if err != nil {
		return 0
	}
	defer rows.Close()

	type queueItem struct {
		queueID int64
		eventID string
		payload []byte
	}
	var items []queueItem
	for rows.Next() {
		var item queueItem
		if err := rows.Scan(&item.queueID, &item.eventID, &item.payload); err != nil {
			continue
		}
		items = append(items, item)
	}
	rows.Close()

	if len(items) == 0 {
		tx.Rollback(ctx)
		return 0
	}

	processed := 0
	for _, item := range items {
		var evt domain.Event
		if err := json.Unmarshal(item.payload, &evt); err != nil {
			_, _ = tx.Exec(ctx, `UPDATE event_queue SET status = 'failed' WHERE id = $1`, item.queueID)
			continue
		}

		inserted, err := aggregation.NewSQL(aggregation.Sum, tx).Ingest(ctx, evt)
		if err != nil {
			_, _ = tx.Exec(ctx, `UPDATE event_queue SET status = 'failed' WHERE id = $1`, item.queueID)
			continue
		}

		// Only update the materialised aggregate when the event was actually inserted.
		// If Ingest hit ON CONFLICT DO NOTHING (duplicate idempotency_key), inserted=false
		// and we must skip this step to avoid double-counting usage.
		if inserted {
			periodStart := time.Date(evt.Timestamp.Year(), evt.Timestamp.Month(), 1, 0, 0, 0, 0, time.UTC)
			periodEnd := periodStart.AddDate(0, 1, 0)
			_, _ = tx.Exec(ctx,
				`INSERT INTO usage_aggregates
				 (customer_id, metric_key, period_start, period_end, agg_value, event_count, updated_at)
				 VALUES ($1,$2,$3,$4,$5,1,NOW())
				 ON CONFLICT (customer_id, metric_key, period_start) DO UPDATE
				 SET agg_value   = usage_aggregates.agg_value + EXCLUDED.agg_value,
				     event_count = usage_aggregates.event_count + 1,
				     updated_at  = NOW()`,
				evt.CustomerID, evt.MetricKey, periodStart, periodEnd, evt.Value,
			)
		}

		_, _ = tx.Exec(ctx, `UPDATE event_queue SET status = 'completed' WHERE id = $1`, item.queueID)
		processed++
	}

	if err := tx.Commit(ctx); err != nil {
		return 0
	}

	var depth int64
	_ = w.db.QueryRow(ctx, `SELECT COUNT(*) FROM event_queue WHERE status = 'pending'`).Scan(&depth)
	w.metrics.QueueDepth.Set(float64(depth))

	return processed
}

// StartCleanup periodically removes expired idempotency keys and completed queue items.
func (w *Worker) StartCleanup(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Hour)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cutoff := time.Now().Add(-time.Duration(w.cfg.DedupWindowHours) * time.Hour)
			tag, _ := w.db.Exec(ctx, `DELETE FROM idempotency_keys WHERE created_at < $1`, cutoff)
			w.log.Debug().Int64("deleted", tag.RowsAffected()).Msg("idempotency keys cleanup")
			_, _ = w.db.Exec(ctx,
				`DELETE FROM event_queue WHERE status IN ('completed','failed') AND created_at < $1`, cutoff)
		}
	}
}
