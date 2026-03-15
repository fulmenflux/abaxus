package invoices

import (
	"context"
	"fmt"
	"time"

	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/pricing"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// Worker auto-creates invoices for completed monthly billing periods.
type Worker struct {
	db  *pgxpool.Pool
	log zerolog.Logger
}

// NewWorker creates a Worker from the application container.
func NewWorker(app *container.App) *Worker {
	return &Worker{db: app.DB, log: app.Log}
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
	// Load all active subscriptions.
	rows, err := w.db.Query(ctx,
		`SELECT id, customer_id, plan_id, plan_version, start_date, end_date, status
		 FROM subscriptions WHERE status = 'active'`)
	if err != nil {
		w.log.Error().Err(err).Msg("invoice worker: failed to query subscriptions")
		return
	}
	defer rows.Close()

	type subRow struct {
		id         string
		customerID string
		startDate  time.Time
		endDate    *time.Time
	}

	var subs []subRow
	for rows.Next() {
		var s subRow
		var planID, planVersion, status string
		if err := rows.Scan(&s.id, &s.customerID, &planID, &planVersion, &s.startDate, &s.endDate, &status); err != nil {
			continue
		}
		subs = append(subs, s)
	}
	rows.Close()

	now := time.Now().UTC()

	for _, sub := range subs {
		// Walk monthly periods from subscription start up to the last completed month.
		periodStart := time.Date(sub.startDate.Year(), sub.startDate.Month(), 1, 0, 0, 0, 0, time.UTC)

		for {
			periodEnd := periodStart.AddDate(0, 1, 0)
			// Only invoice completed periods (period_end <= now).
			if !periodEnd.Before(now) && !periodEnd.Equal(now) {
				break
			}
			// Stop if subscription ended before this period.
			if sub.endDate != nil && sub.endDate.Before(periodStart) {
				break
			}

			idempotencyKey := fmt.Sprintf("auto_%s_%s", sub.id, periodStart.Format("2006-01"))

			// Skip if invoice already exists.
			if _, err := getInvoiceByIdempKey(ctx, w.db, idempotencyKey); err == nil {
				periodStart = periodEnd
				continue
			}

			calcKey := fmt.Sprintf("autocalc_%s_%s", sub.id, periodStart.Format("2006-01"))
			result, err := pricing.Compute(ctx, w.db, domain.CalculateRequest{
				CustomerID:     sub.customerID,
				SubscriptionID: sub.id,
				PeriodStart:    periodStart.Format(time.RFC3339),
				PeriodEnd:      periodEnd.Format(time.RFC3339),
				IdempotencyKey: calcKey,
			})
			if err != nil {
				w.log.Error().Err(err).
					Str("subscription_id", sub.id).
					Str("period", periodStart.Format("2006-01")).
					Msg("invoice worker: calculation failed")
				periodStart = periodEnd
				continue
			}

			billings := []domain.InvoiceSubscriptionBilling{{
				SubscriptionID: sub.id,
				CalculationID:  result.CalculationID,
				Amount:         result.TotalAmount,
				LineItems:      result.LineItems,
			}}
			_, insertErr := insertInvoice(ctx, w.db,
				sub.customerID, billings, result.TotalAmount, result.Currency,
				"auto", idempotencyKey, periodStart, periodEnd)
			if insertErr != nil {
				w.log.Error().Err(insertErr).
					Str("subscription_id", sub.id).
					Str("period", periodStart.Format("2006-01")).
					Msg("invoice worker: insert failed")
			} else {
				w.log.Info().
					Str("subscription_id", sub.id).
					Str("period", periodStart.Format("2006-01")).
					Str("amount", result.TotalAmount.String()).
					Msg("invoice worker: auto invoice created")
			}

			periodStart = periodEnd
		}
	}
}
