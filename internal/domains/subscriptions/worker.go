package subscriptions

import (
	"context"
	"encoding/json"
	"time"

	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

const (
	amendmentPollInterval = 60 * time.Second
	amendmentBatchSize    = 50
)

// AmendmentWorker polls subscription_amendments and applies scheduled ones.
type AmendmentWorker struct {
	db  *pgxpool.Pool
	log zerolog.Logger
}

// NewAmendmentWorker creates an AmendmentWorker from the application container.
func NewAmendmentWorker(app *container.App) *AmendmentWorker {
	return &AmendmentWorker{db: app.DB, log: app.Log}
}

// Start runs the poll loop until ctx is cancelled.
func (w *AmendmentWorker) Start(ctx context.Context) {
	w.log.Info().Msg("amendment worker started")
	ticker := time.NewTicker(amendmentPollInterval)
	defer ticker.Stop()

	// Run immediately on start, then on each tick.
	w.process(ctx)
	for {
		select {
		case <-ctx.Done():
			w.log.Info().Msg("amendment worker stopped")
			return
		case <-ticker.C:
			w.process(ctx)
		}
	}
}

// process fetches and applies all due amendments in a single pass.
func (w *AmendmentWorker) process(ctx context.Context) {
	rows, err := w.db.Query(ctx,
		`SELECT id, subscription_id, type, payload
		 FROM subscription_amendments
		 WHERE status = 'scheduled' AND effective_at <= NOW()
		 ORDER BY effective_at ASC
		 LIMIT $1
		 FOR UPDATE SKIP LOCKED`,
		amendmentBatchSize,
	)
	if err != nil {
		if ctx.Err() == nil {
			w.log.Error().Err(err).Msg("amendment worker: query failed")
		}
		return
	}

	type row struct {
		id      string
		subID   string
		amdType string
		payload json.RawMessage
	}
	var pending []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.id, &r.subID, &r.amdType, &r.payload); err != nil {
			w.log.Error().Err(err).Msg("amendment worker: scan failed")
			continue
		}
		pending = append(pending, r)
	}
	rows.Close()

	for _, r := range pending {
		if err := w.apply(ctx, r.id, r.subID, r.amdType, r.payload); err != nil {
			w.log.Error().Err(err).
				Str("amendment_id", r.id).
				Str("type", r.amdType).
				Msg("amendment worker: apply failed")
		}
	}
}

// apply executes one amendment inside a transaction.
func (w *AmendmentWorker) apply(ctx context.Context, id, subID, amdType string, payload json.RawMessage) error {
	tx, err := w.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	switch amdType {
	case "plan_change":
		var p struct {
			NewPlanID      string `json:"new_plan_id"`
			NewPlanVersion string `json:"new_plan_version"`
		}
		if err := json.Unmarshal(payload, &p); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`UPDATE subscriptions SET plan_id=$1, plan_version=$2 WHERE id=$3`,
			p.NewPlanID, p.NewPlanVersion, subID,
		); err != nil {
			return err
		}
	case "override_update":
		if _, err := tx.Exec(ctx,
			`UPDATE subscriptions SET overrides=$1 WHERE id=$2`,
			payload, subID,
		); err != nil {
			return err
		}
	case "pause":
		if _, err := tx.Exec(ctx,
			`UPDATE subscriptions SET status='paused' WHERE id=$1`,
			subID,
		); err != nil {
			return err
		}
	case "resume":
		if _, err := tx.Exec(ctx,
			`UPDATE subscriptions SET status='active' WHERE id=$1`,
			subID,
		); err != nil {
			return err
		}
	case "cancel":
		if _, err := tx.Exec(ctx,
			`UPDATE subscriptions SET status='cancelled', end_date=NOW() WHERE id=$1`,
			subID,
		); err != nil {
			return err
		}
	}

	if _, err := tx.Exec(ctx,
		`UPDATE subscription_amendments SET status='applied', applied_at=$1 WHERE id=$2`,
		time.Now().UTC(), id,
	); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return err
	}

	w.log.Info().
		Str("amendment_id", id).
		Str("subscription_id", subID).
		Str("type", amdType).
		Msg("amendment applied")
	return nil
}
