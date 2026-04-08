package invoices

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/payments"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog"
	"github.com/shopspring/decimal"
)

type invoiceService struct {
	repo        InvoiceRepository
	calc        Calculator
	paymentsSvc *payments.Service
	log         zerolog.Logger
}

func newInvoiceService(repo InvoiceRepository, calc Calculator, paymentsSvc *payments.Service, log zerolog.Logger) InvoiceService {
	return &invoiceService{repo: repo, calc: calc, paymentsSvc: paymentsSvc, log: log}
}

func (s *invoiceService) Create(ctx context.Context, input domain.InvoiceInput) (domain.Invoice, error) {
	if len(input.SubscriptionIDs) == 0 {
		return domain.Invoice{}, &domain.APIError{Code: "VALIDATION_ERROR",
			Message: "subscription_ids (non-empty) is required"}
	}

	var periodStartStr, periodEndStr string
	if input.CutoffDate != "" {
		cutoff, err := time.Parse(time.RFC3339, input.CutoffDate)
		if err != nil {
			return domain.Invoice{}, &domain.APIError{Code: "VALIDATION_ERROR",
				Message: "cutoff_date must be RFC3339", Field: "cutoff_date"}
		}
		derived, err := s.derivePeriodStart(ctx, input.CustomerID, input.SubscriptionIDs)
		if err != nil {
			return domain.Invoice{}, &domain.APIError{Code: "UNPROCESSABLE", Message: err.Error()}
		}
		periodStartStr = derived.UTC().Format(time.RFC3339)
		periodEndStr = cutoff.UTC().Format(time.RFC3339)
	} else {
		if input.PeriodStart == "" || input.PeriodEnd == "" {
			return domain.Invoice{}, &domain.APIError{Code: "VALIDATION_ERROR",
				Message: "either cutoff_date or both period_start and period_end are required"}
		}
		periodStartStr = input.PeriodStart
		periodEndStr = input.PeriodEnd
	}

	idempotencyKey := input.IdempotencyKey
	if idempotencyKey == "" {
		sorted := append([]string(nil), input.SubscriptionIDs...)
		sort.Strings(sorted)
		idempotencyKey = fmt.Sprintf("inv_%s_%s_%s",
			input.CustomerID, strings.Join(sorted, "+"), periodStartStr[:7])
	}

	if inv, err := s.repo.GetByIdempotencyKey(ctx, idempotencyKey); err == nil {
		return inv, nil
	}

	billings, total, currency, err := s.computeBillings(ctx,
		input.CustomerID, input.SubscriptionIDs, periodStartStr, periodEndStr)
	if err != nil {
		return domain.Invoice{}, err
	}

	periodStart, _ := time.Parse(time.RFC3339, periodStartStr)
	periodEnd, _ := time.Parse(time.RFC3339, periodEndStr)

	inv, err := s.insertAndLog(ctx, InvoiceInsertInput{
		CustomerID:     input.CustomerID,
		Billings:       billings,
		Total:          total,
		Currency:       currency,
		Source:         "manual",
		IdempotencyKey: idempotencyKey,
		PeriodStart:    periodStart,
		PeriodEnd:      periodEnd,
	})
	return inv, err
}

func (s *invoiceService) BulkCreate(ctx context.Context, cutoff time.Time) (domain.BulkInvoiceResult, error) {
	result := domain.BulkInvoiceResult{
		Errors:   []domain.BulkInvoiceError{},
		Invoices: []domain.Invoice{},
	}

	customerIDs, err := s.repo.ListActiveCustomerIDs(ctx)
	if err != nil {
		return result, err
	}

	for _, customerID := range customerIDs {
		hasIssued, _ := s.repo.HasOutstandingIssuedInvoice(ctx, customerID)
		if hasIssued {
			result.SkippedExisting++
			continue
		}

		subIDs, err := s.repo.ListActiveSubscriptionIDsForCustomer(ctx, customerID)
		if err != nil {
			result.Errors = append(result.Errors, domain.BulkInvoiceError{CustomerID: customerID, Error: err.Error()})
			continue
		}
		if len(subIDs) == 0 {
			continue
		}

		periodStart, err := s.derivePeriodStart(ctx, customerID, subIDs)
		if err != nil {
			result.Errors = append(result.Errors, domain.BulkInvoiceError{CustomerID: customerID, Error: err.Error()})
			continue
		}

		sorted := append([]string(nil), subIDs...)
		sort.Strings(sorted)
		idempKey := fmt.Sprintf("bulk_%s_%s_%s",
			customerID, strings.Join(sorted, "+"), cutoff.Format("2006-01"))

		if _, err := s.repo.GetByIdempotencyKey(ctx, idempKey); err == nil {
			result.SkippedExisting++
			continue
		}

		periodStartStr := periodStart.UTC().Format(time.RFC3339)
		periodEndStr := cutoff.UTC().Format(time.RFC3339)

		billings, total, currency, err := s.computeBillings(ctx, customerID, subIDs, periodStartStr, periodEndStr)
		if err != nil {
			if apiErr, ok := err.(*domain.APIError); ok {
				result.Errors = append(result.Errors, domain.BulkInvoiceError{CustomerID: customerID, Error: apiErr.Message})
			} else {
				result.Errors = append(result.Errors, domain.BulkInvoiceError{CustomerID: customerID, Error: err.Error()})
			}
			continue
		}

		if total.IsZero() {
			result.SkippedZero++
			continue
		}

		inv, err := s.insertAndLog(ctx, InvoiceInsertInput{
			CustomerID:     customerID,
			Billings:       billings,
			Total:          total,
			Currency:       currency,
			Source:         "manual",
			IdempotencyKey: idempKey,
			PeriodStart:    periodStart,
			PeriodEnd:      cutoff,
		})
		if err != nil {
			result.Errors = append(result.Errors, domain.BulkInvoiceError{CustomerID: customerID, Error: err.Error()})
			continue
		}

		result.Created++
		result.Invoices = append(result.Invoices, inv)
	}
	return result, nil
}

func (s *invoiceService) Get(ctx context.Context, id string) (domain.Invoice, error) {
	return s.repo.GetByID(ctx, id)
}

func (s *invoiceService) List(ctx context.Context, customerID, statusFilter string) ([]domain.Invoice, error) {
	return s.repo.List(ctx, InvoiceListFilter{CustomerID: customerID, StatusFilter: statusFilter})
}

func (s *invoiceService) ListEvents(ctx context.Context, invoiceID string) ([]domain.InvoiceEvent, error) {
	return s.repo.ListEvents(ctx, invoiceID)
}

func (s *invoiceService) SendEmail(ctx context.Context, invoiceID string) error {
	customerID, err := s.repo.GetCustomerID(ctx, invoiceID)
	if err != nil {
		if err == pgx.ErrNoRows {
			return &domain.APIError{Code: "NOT_FOUND", Message: "Invoice not found"}
		}
		return err
	}
	customerName := s.repo.GetCustomerName(ctx, customerID)
	return s.repo.LogEvent(ctx, invoiceID, "email_sent", "user", map[string]any{
		"customer_id":   customerID,
		"customer_name": customerName,
		"subject":       "Invoice " + invoiceID,
		"status":        "sent",
	})
}

func (s *invoiceService) MarkEmailViewed(ctx context.Context, invoiceID string) error {
	exists, err := s.repo.ExistsInvoice(ctx, invoiceID)
	if err != nil {
		return err
	}
	if !exists {
		return &domain.APIError{Code: "NOT_FOUND", Message: "Invoice not found"}
	}
	return s.repo.LogEvent(ctx, invoiceID, "email_viewed", "user", map[string]any{"status": "viewed"})
}

func (s *invoiceService) Charge(ctx context.Context, invoiceID string) (ChargeResult, error) {
	inv, err := s.repo.GetForCharge(ctx, invoiceID)
	if err != nil {
		if err == pgx.ErrNoRows {
			return ChargeResult{}, &domain.APIError{Code: "NOT_FOUND", Message: "Invoice not found"}
		}
		return ChargeResult{}, err
	}
	if inv.Status != "issued" {
		return ChargeResult{}, &domain.APIError{Code: "INVALID_STATE",
			Message: fmt.Sprintf("invoice is already %s", inv.Status)}
	}

	result, err := s.paymentsSvc.Charge(ctx, inv.CustomerID, inv.TotalAmount, inv.Currency)
	if err != nil {
		_ = s.repo.LogEvent(ctx, invoiceID, "payment_failed", "system", map[string]any{"error": err.Error()})
		return ChargeResult{}, err
	}

	_ = s.repo.UpdateStatus(ctx, invoiceID, "paid")
	_ = s.repo.LogEvent(ctx, invoiceID, "payment_charged", "system", map[string]any{
		"provider":                result.Provider,
		"provider_transaction_id": result.ProviderTransactionID,
		"amount":                  inv.TotalAmount.String(),
		"currency":                inv.Currency,
		"status":                  result.Status,
	})

	return ChargeResult{
		Provider:              result.Provider,
		ProviderTransactionID: result.ProviderTransactionID,
		Amount:                inv.TotalAmount,
		Currency:              inv.Currency,
		Status:                result.Status,
	}, nil
}

func (s *invoiceService) Archive(ctx context.Context, invoiceID string) (domain.Invoice, error) {
	inv, err := s.repo.GetByID(ctx, invoiceID)
	if err != nil {
		if err == pgx.ErrNoRows {
			return domain.Invoice{}, &domain.APIError{Code: "NOT_FOUND", Message: "Invoice not found"}
		}
		return domain.Invoice{}, err
	}
	if inv.Status == "archived" {
		return domain.Invoice{}, &domain.APIError{Code: "INVALID_STATE", Message: "invoice is already archived"}
	}
	if err := s.repo.UpdateStatus(ctx, invoiceID, "archived"); err != nil {
		return domain.Invoice{}, err
	}
	_ = s.repo.LogEvent(ctx, invoiceID, "archived", "user", map[string]any{"previous_status": inv.Status})
	return s.repo.GetByID(ctx, invoiceID)
}

func (s *invoiceService) RunAutoInvoicing(ctx context.Context) error {
	return s.runAutoInvoicingImpl(ctx)
}

// ── private helpers ───────────────────────────────────────────────────────────

func (s *invoiceService) runAutoInvoicingImpl(ctx context.Context) error {
	subs, err := s.repo.ListActiveSubscriptionsForAutoInvoicing(ctx)
	if err != nil {
		s.log.Error().Err(err).Msg("invoice worker: failed to query subscriptions")
		return err
	}
	now := time.Now().UTC()
	for _, sub := range subs {
		periodStart := time.Date(sub.StartDate.Year(), sub.StartDate.Month(), 1, 0, 0, 0, 0, time.UTC)
		for {
			periodEnd := periodStart.AddDate(0, 1, 0)
			if !periodEnd.Before(now) && !periodEnd.Equal(now) {
				break
			}
			if sub.EndDate != nil && sub.EndDate.Before(periodStart) {
				break
			}
			idempotencyKey := fmt.Sprintf("auto_%s_%s", sub.ID, periodStart.Format("2006-01"))
			if _, err := s.repo.GetByIdempotencyKey(ctx, idempotencyKey); err == nil {
				periodStart = periodEnd
				continue
			}
			calcKey := fmt.Sprintf("autocalc_%s_%s", sub.ID, periodStart.Format("2006-01"))
			result, err := s.calc(ctx, domain.CalculateRequest{
				CustomerID:     sub.CustomerID,
				SubscriptionID: sub.ID,
				PeriodStart:    periodStart.Format(time.RFC3339),
				PeriodEnd:      periodEnd.Format(time.RFC3339),
				IdempotencyKey: calcKey,
			})
			if err != nil {
				s.log.Error().Err(err).
					Str("subscription_id", sub.ID).
					Str("period", periodStart.Format("2006-01")).
					Msg("invoice worker: calculation failed")
				periodStart = periodEnd
				continue
			}
			billings := []domain.InvoiceSubscriptionBilling{{
				SubscriptionID: sub.ID,
				CalculationID:  result.CalculationID,
				Amount:         result.TotalAmount,
				LineItems:      result.LineItems,
			}}
			inv, insertErr := s.insertAndLog(ctx, InvoiceInsertInput{
				CustomerID:     sub.CustomerID,
				Billings:       billings,
				Total:          result.TotalAmount,
				Currency:       result.Currency,
				Source:         "auto",
				IdempotencyKey: idempotencyKey,
				PeriodStart:    periodStart,
				PeriodEnd:      periodEnd,
			})
			if insertErr != nil {
				s.log.Error().Err(insertErr).
					Str("subscription_id", sub.ID).
					Str("period", periodStart.Format("2006-01")).
					Msg("invoice worker: insert failed")
			} else {
				s.log.Info().
					Str("subscription_id", sub.ID).
					Str("period", periodStart.Format("2006-01")).
					Str("amount", result.TotalAmount.String()).
					Str("invoice_id", inv.ID).
					Msg("invoice worker: auto invoice created")
			}
			periodStart = periodEnd
		}
	}
	return nil
}

func (s *invoiceService) derivePeriodStart(ctx context.Context, customerID string, subIDs []string) (time.Time, error) {
	t, found, err := s.repo.GetLastInvoicePeriodEnd(ctx, customerID)
	if err != nil {
		return time.Time{}, err
	}
	if found {
		return t, nil
	}
	if len(subIDs) == 0 {
		return time.Time{}, errors.New("no prior invoice and no subscriptions to derive period start from")
	}
	var earliest time.Time
	for i, subID := range subIDs {
		sd, err := s.repo.GetSubscriptionStartDate(ctx, subID)
		if err != nil {
			continue
		}
		if i == 0 || sd.Before(earliest) {
			earliest = sd
		}
	}
	if earliest.IsZero() {
		return time.Time{}, errors.New("could not determine period start from subscription start dates")
	}
	return earliest, nil
}

func (s *invoiceService) computeBillings(
	ctx context.Context,
	customerID string, subscriptionIDs []string,
	periodStart, periodEnd string,
) ([]domain.InvoiceSubscriptionBilling, decimal.Decimal, string, error) {
	var billings []domain.InvoiceSubscriptionBilling
	total := decimal.Zero
	currency := ""

	for _, subID := range subscriptionIDs {
		calcKey := fmt.Sprintf("calc_%s_%s_%s", customerID, subID, periodStart[:7])
		result, err := s.calc(ctx, domain.CalculateRequest{
			CustomerID:     customerID,
			SubscriptionID: subID,
			PeriodStart:    periodStart,
			PeriodEnd:      periodEnd,
			IdempotencyKey: calcKey,
		})
		if err != nil {
			code := "INTERNAL_ERROR"
			if err.Error() == "subscription not found" || err.Error() == "plan version not found" {
				code = "NOT_FOUND"
			}
			return nil, decimal.Zero, "", &domain.APIError{Code: code, Message: err.Error()}
		}
		billings = append(billings, domain.InvoiceSubscriptionBilling{
			SubscriptionID: subID,
			CalculationID:  result.CalculationID,
			Amount:         result.TotalAmount,
			LineItems:      result.LineItems,
		})
		total = total.Add(result.TotalAmount)
		if currency == "" {
			currency = result.Currency
		}
	}
	return billings, total, currency, nil
}

func (s *invoiceService) insertAndLog(ctx context.Context, inp InvoiceInsertInput) (domain.Invoice, error) {
	inv, err := s.repo.Insert(ctx, inp)
	if err != nil {
		return domain.Invoice{}, err
	}
	_ = s.repo.LogEvent(ctx, inv.ID, "issued", inp.Source, map[string]any{
		"total_amount": inp.Total.String(),
		"currency":     inp.Currency,
		"source":       inp.Source,
	})
	return inv, nil
}