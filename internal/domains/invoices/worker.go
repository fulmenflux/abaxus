package invoices

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/pricing"
	"github.com/abaxus/abaxus-api/internal/domains/wallets"
	"github.com/abaxus/abaxus-api/internal/payments"
	"github.com/rs/zerolog"
)

// Worker auto-creates invoices for completed monthly billing periods.
type Worker struct {
	svc InvoiceService
	log zerolog.Logger
}

// NewWorker creates a Worker from the application container.
func NewWorker(app *container.App) *Worker {
	repo := NewPostgresRepository(app.DB)
	calc := Calculator(func(ctx context.Context, req domain.CalculateRequest) (*domain.CalculationResult, error) {
		return pricing.Compute(ctx, app.DB, req)
	})
	svc := newInvoiceService(repo, calc, payments.NewService(app.DB, app.Cfg.Security.EncryptionKey, payments.DefaultRegistry()), wallets.NewService(app.DB), app.Log)
	return &Worker{svc: svc, log: app.Log}
}

// Start runs the worker until ctx is cancelled. It ticks once per hour.
func (w *Worker) Start(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Hour)
	defer ticker.Stop()

	w.log.Info().Msg("invoice worker started")
	w.run(ctx) // run immediately on startup

	for {
		select {
		case <-ctx.Done():
			w.log.Info().Msg("invoice worker stopped")
			return
		case <-ticker.C:
			w.run(ctx)
		}
	}
}

func (w *Worker) run(ctx context.Context) {
	if err := w.svc.RunAutoInvoicing(ctx); err != nil {
		w.log.Error().Err(err).Msg("invoice worker: run failed")
	}
}
