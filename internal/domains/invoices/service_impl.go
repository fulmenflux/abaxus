package invoices

import (
	"context"
	"errors"
	"fmt"
	"github.com/abaxus/abaxus-api/internal/projectctx"
	"sort"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/wallets"
	"github.com/abaxus/abaxus-api/internal/payments"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog"
	"github.com/shopspring/decimal"
)

type invoiceService struct {
	repo        InvoiceRepository
	calc        Calculator
	paymentsSvc *payments.Service
	wallet      Wallet
	log         zerolog.Logger
}

// Wallet is the prepaid credit an invoice draws on when it is charged.
type Wallet interface {
	Balance(ctx context.Context, customerID string) (decimal.Decimal, string, bool, error)
	Debit(ctx context.Context, customerID string, p wallets.Posting) (wallets.Entry, bool, error)
	Grant(ctx context.Context, customerID string, p wallets.Posting) (wallets.Entry, bool, error)
	EntryByReference(ctx context.Context, customerID, reference string) (wallets.Entry, bool, error)
}

func newInvoiceService(repo InvoiceRepository, calc Calculator, paymentsSvc *payments.Service, wallet Wallet, log zerolog.Logger) InvoiceService {
	return &invoiceService{repo: repo, calc: calc, paymentsSvc: paymentsSvc, wallet: wallet, log: log}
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
	// What used to be read customer by customer (open invoice, active
	// subscriptions, their start dates, last invoiced period, existing
	// invoice for the key) is read for all customers in a few statements.
	inputs, err := s.repo.BulkInvoicingInputs(ctx)
	if err != nil {
		return result, err
	}
	bulkKey := func(customerID string, subs []SubscriptionStart) string {
		sorted := make([]string, len(subs))
		for i, sub := range subs {
			sorted[i] = sub.ID
		}
		sort.Strings(sorted)
		return fmt.Sprintf("bulk_%s_%s_%s", customerID, strings.Join(sorted, "+"), cutoff.Format("2006-01"))
	}
	var keys []string
	for _, customerID := range customerIDs {
		if subs := inputs.Subscriptions[customerID]; !inputs.OutstandingIssued[customerID] && len(subs) > 0 {
			keys = append(keys, bulkKey(customerID, subs))
		}
	}
	existing, err := s.repo.ExistingIdempotencyKeys(ctx, keys)
	if err != nil {
		return result, err
	}

	for _, customerID := range customerIDs {
		if inputs.OutstandingIssued[customerID] {
			result.SkippedExisting++
			continue
		}

		subs := inputs.Subscriptions[customerID]
		if len(subs) == 0 {
			continue
		}
		subIDs := make([]string, len(subs))
		for i, sub := range subs {
			subIDs[i] = sub.ID
		}

		periodStart, found := inputs.LastPeriodEnd[customerID]
		if !found {
			periodStart = subs[0].StartDate
			for _, sub := range subs[1:] {
				if sub.StartDate.Before(periodStart) {
					periodStart = sub.StartDate
				}
			}
		}

		idempKey := bulkKey(customerID, subs)
		if existing[idempKey] {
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

	credit, err := s.applyCredit(ctx, invoiceID, inv)
	if err != nil {
		return ChargeResult{}, err
	}
	due := inv.TotalAmount.Sub(credit)

	// Prepaid credit covered everything: no card is charged.
	if !due.IsPositive() {
		_ = s.repo.UpdateStatus(ctx, invoiceID, "paid")
		_ = s.repo.LogEvent(ctx, invoiceID, "paid_with_credit", "system", map[string]any{
			"credit_applied": credit.String(), "currency": inv.Currency,
		})
		return ChargeResult{Provider: "prepaid_credit", Amount: decimal.Zero, Currency: inv.Currency, Status: "paid", CreditApplied: credit}, nil
	}

	result, err := s.paymentsSvc.Charge(ctx, inv.CustomerID, due, inv.Currency)
	if err != nil {
		// The card failed: give the credit back so the customer is not out of pocket.
		s.releaseCredit(ctx, invoiceID, inv.CustomerID, credit)
		_ = s.repo.LogEvent(ctx, invoiceID, "payment_failed", "system", map[string]any{"error": err.Error()})
		return ChargeResult{}, err
	}

	_ = s.repo.UpdateStatus(ctx, invoiceID, "paid")
	_ = s.repo.LogEvent(ctx, invoiceID, "payment_charged", "system", map[string]any{
		"provider":                result.Provider,
		"provider_transaction_id": result.ProviderTransactionID,
		"amount":                  due.String(),
		"credit_applied":          credit.String(),
		"currency":                inv.Currency,
		"status":                  result.Status,
	})

	return ChargeResult{
		Provider:              result.Provider,
		ProviderTransactionID: result.ProviderTransactionID,
		Amount:                due,
		Currency:              inv.Currency,
		Status:                result.Status,
		CreditApplied:         credit,
	}, nil
}

// applyCredit draws the customer's prepaid credit down against the invoice, up
// to the invoice total, and records how much on the invoice.
//
// Each attempt has its own debit reference, "invoice:<id>:<attempt>". A retry
// after a crash between the debit and the bookkeeping finds the entry by its
// reference and records it instead of debiting again. An attempt whose card
// charge failed is closed by returning the credit and moving to the next
// attempt number, so the next charge can use the credit again.
func (s *invoiceService) applyCredit(ctx context.Context, invoiceID string, inv InvoiceForCharge) (decimal.Decimal, error) {
	if s.wallet == nil {
		return decimal.Zero, nil
	}
	applied, attempt, err := s.repo.CreditState(ctx, invoiceID)
	if err != nil {
		return decimal.Zero, err
	}
	if applied.IsPositive() {
		return applied, nil // already taken by an earlier call of this attempt
	}
	ref := fmt.Sprintf("invoice:%s:%d", invoiceID, attempt)

	if e, ok, err := s.wallet.EntryByReference(ctx, inv.CustomerID, ref); err != nil {
		return decimal.Zero, err
	} else if ok { // debited, then the process stopped before recording it
		used := e.Amount.Neg()
		return used, s.repo.SetCredit(ctx, invoiceID, used, attempt)
	}

	bal, cur, exists, err := s.wallet.Balance(ctx, inv.CustomerID)
	if err != nil {
		return decimal.Zero, err
	}
	// Credit is never converted between currencies.
	if !exists || !strings.EqualFold(cur, inv.Currency) {
		return decimal.Zero, nil
	}
	use := decimal.Min(bal, inv.TotalAmount).Round(6)
	if !use.IsPositive() {
		return decimal.Zero, nil
	}
	if _, _, err := s.wallet.Debit(ctx, inv.CustomerID, wallets.Posting{
		Amount: use, Reference: ref, Note: "Applied to invoice " + invoiceID,
	}); err != nil {
		if errors.Is(err, wallets.ErrInsufficient) {
			return decimal.Zero, nil // another charge used the credit first
		}
		return decimal.Zero, err
	}
	if err := s.repo.SetCredit(ctx, invoiceID, use, attempt); err != nil {
		return decimal.Zero, err
	}
	_ = s.repo.LogEvent(ctx, invoiceID, "credit_applied", "system", map[string]any{"amount": use.String(), "currency": inv.Currency})
	return use, nil
}

// releaseCredit returns credit taken for an invoice whose card charge failed.
func (s *invoiceService) releaseCredit(ctx context.Context, invoiceID, customerID string, credit decimal.Decimal) {
	if s.wallet == nil || !credit.IsPositive() {
		return
	}
	_, attempt, err := s.repo.CreditState(ctx, invoiceID)
	if err != nil {
		s.log.Error().Err(err).Str("invoice", invoiceID).Msg("could not read credit state to return credit")
		return
	}
	if _, _, err := s.wallet.Grant(ctx, customerID, wallets.Posting{
		Amount: credit, Reference: fmt.Sprintf("invoice:%s:%d:refund", invoiceID, attempt), Note: "Card charge failed, credit returned",
	}); err != nil {
		s.log.Error().Err(err).Str("invoice", invoiceID).Msg("could not return prepaid credit after a failed charge")
		return
	}
	_ = s.repo.SetCredit(ctx, invoiceID, decimal.Zero, attempt+1)
	_ = s.repo.LogEvent(ctx, invoiceID, "credit_returned", "system", map[string]any{"amount": credit.String()})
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
	// Which (subscription, month) pairs are already invoiced, for all
	// subscriptions at once: the loop below used to ask once per month of each
	// subscription's history, on every run.
	var keys []string
	for _, sub := range subs {
		forEachDueMonth(sub, now, func(periodStart time.Time) { keys = append(keys, autoKey(sub.ID, periodStart)) })
	}
	invoiced, err := s.repo.ExistingIdempotencyKeys(ctx, keys)
	if err != nil {
		s.log.Error().Err(err).Msg("invoice worker: failed to read existing invoices")
		return err
	}
	for _, sub := range subs {
		// The worker has no request: act inside the subscription's own project, so invoices are numbered
		// in that project's series and customer ids resolve there.
		ctx := projectctx.With(ctx, sub.ProjectID)
		periodStart := time.Date(sub.StartDate.Year(), sub.StartDate.Month(), 1, 0, 0, 0, 0, time.UTC)
		for {
			periodEnd := periodStart.AddDate(0, 1, 0)
			if !periodEnd.Before(now) && !periodEnd.Equal(now) {
				break
			}
			if sub.EndDate != nil && sub.EndDate.Before(periodStart) {
				break
			}
			idempotencyKey := autoKey(sub.ID, periodStart)
			if invoiced[idempotencyKey] {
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

// autoKey is the idempotency key of the auto invoice of a subscription's month.
func autoKey(subID string, periodStart time.Time) string {
	return fmt.Sprintf("auto_%s_%s", subID, periodStart.Format("2006-01"))
}

// forEachDueMonth calls f with the start of every month of sub that has ended
// by now, the months the auto-invoicing loop visits.
func forEachDueMonth(sub ActiveSubscriptionRow, now time.Time, f func(periodStart time.Time)) {
	periodStart := time.Date(sub.StartDate.Year(), sub.StartDate.Month(), 1, 0, 0, 0, 0, time.UTC)
	for {
		periodEnd := periodStart.AddDate(0, 1, 0)
		if !periodEnd.Before(now) && !periodEnd.Equal(now) {
			return
		}
		if sub.EndDate != nil && sub.EndDate.Before(periodStart) {
			return
		}
		f(periodStart)
		periodStart = periodEnd
	}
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
