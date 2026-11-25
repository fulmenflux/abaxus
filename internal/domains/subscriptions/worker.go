package subscriptions

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/rs/zerolog"
)

const (
	amendmentPollInterval = 60 * time.Second
	amendmentBatchSize    = 50
)

// AmendmentWorker polls subscription_amendments and applies scheduled ones.
type AmendmentWorker struct {
	svc SubscriptionService
	log zerolog.Logger
}

// NewAmendmentWorker creates an AmendmentWorker from the application container.
func NewAmendmentWorker(app *container.App) *AmendmentWorker {
	repo := NewPostgresRepository(app.DB)
	svc := newSubscriptionService(repo, app.Audit, app.Log)
	return &AmendmentWorker{svc: svc, log: app.Log}
}

// Start runs the poll loop until ctx is cancelled.
func (w *AmendmentWorker) Start(ctx context.Context) {
	w.log.Info().Msg("amendment worker started")
	ticker := time.NewTicker(amendmentPollInterval)
	defer ticker.Stop()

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

func (w *AmendmentWorker) process(ctx context.Context) {
	if err := w.svc.ProcessAmendments(ctx); err != nil {
		if ctx.Err() == nil {
			w.log.Error().Err(err).Msg("amendment worker: process failed")
		}
	}
}
