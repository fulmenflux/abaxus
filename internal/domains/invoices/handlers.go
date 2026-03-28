// Package invoices handles invoice creation and listing.
package invoices

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/pricing"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/payments"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
	"github.com/shopspring/decimal"
)

// Handler serves /v1/invoices endpoints.
type Handler struct {
	db       *pgxpool.Pool
	log      zerolog.Logger
	payments *payments.Service
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{
		db:       app.DB,
		log:      app.Log,
		payments: payments.NewService(app.DB, app.Cfg.EncryptionKey),
	}
}

// Create handles POST /v1/invoices.
// Accepts one or more subscription IDs; each becomes a billing entry in the invoice.
// Period can be supplied explicitly (period_start + period_end) or via cutoff_date alone,
// in which case period_start is derived from the customer's last invoice or earliest
// subscription start date.
func (h *Handler) Create(c *fiber.Ctx) error {
	var input domain.InvoiceInput
	if !apperr.ReadJSON(c, &input) {
		return nil
	}
	if len(input.SubscriptionIDs) == 0 {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"subscription_ids (non-empty) is required", "")
	}

	// Resolve the billing period.
	var periodStartStr, periodEndStr string
	if input.CutoffDate != "" {
		cutoff, err := time.Parse(time.RFC3339, input.CutoffDate)
		if err != nil {
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
				"cutoff_date must be RFC3339", "cutoff_date")
		}
		derived, err := derivePeriodStart(c.UserContext(), h.db, input.CustomerID, input.SubscriptionIDs)
		if err != nil {
			return apperr.WriteError(c, fiber.StatusUnprocessableEntity, "UNPROCESSABLE",
				err.Error(), "")
		}
		periodStartStr = derived.UTC().Format(time.RFC3339)
		periodEndStr = cutoff.UTC().Format(time.RFC3339)
	} else {
		if input.PeriodStart == "" || input.PeriodEnd == "" {
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
				"either cutoff_date or both period_start and period_end are required", "")
		}
		periodStartStr = input.PeriodStart
		periodEndStr = input.PeriodEnd
	}

	// Stable idempotency key.
	idempotencyKey := input.IdempotencyKey
	if idempotencyKey == "" {
		sorted := append([]string(nil), input.SubscriptionIDs...)
		sort.Strings(sorted)
		idempotencyKey = fmt.Sprintf("inv_%s_%s_%s",
			input.CustomerID, strings.Join(sorted, "+"), periodStartStr[:7])
	}

	// Return existing invoice on idempotency match.
	if inv, err := getInvoiceByIdempKey(c.UserContext(), h.db, idempotencyKey); err == nil {
		return apperr.WriteJSON(c, fiber.StatusOK, inv)
	}

	billings, total, currency, apiErr := computeBillings(
		c.UserContext(), h.db, input.CustomerID, input.SubscriptionIDs,
		periodStartStr, periodEndStr,
	)
	if apiErr != nil {
		return c.Status(apiErr.status).JSON(domain.APIErrorResponse{Error: apiErr.err})
	}

	periodStart, _ := time.Parse(time.RFC3339, periodStartStr)
	periodEnd, _   := time.Parse(time.RFC3339, periodEndStr)

	inv, err := insertInvoice(c.UserContext(), h.db,
		input.CustomerID, billings, total, currency,
		"manual", idempotencyKey, periodStart, periodEnd)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to create invoice", "")
	}
	return apperr.WriteJSON(c, fiber.StatusCreated, inv)
}

// BulkCreate handles POST /v1/invoices/bulk.
// Creates invoices for every active customer × all their active subscriptions
// up to cutoff_date. Each customer's period_start is derived individually:
// the period_end of their last invoice, or the earliest active subscription
// start_date if they have never been invoiced.
// Customers with any outstanding issued invoice, a $0 total, or no active
// subscriptions are silently skipped. Re-running the same cutoff is safe.
func (h *Handler) BulkCreate(c *fiber.Ctx) error {
	var input domain.BulkInvoiceInput
	if !apperr.ReadJSON(c, &input) {
		return nil
	}
	if input.CutoffDate == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"cutoff_date is required", "cutoff_date")
	}
	cutoff, err := time.Parse(time.RFC3339, input.CutoffDate)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"cutoff_date must be RFC3339", "cutoff_date")
	}

	ctx := c.UserContext()

	// Load all active customers.
	custRows, err := h.db.Query(ctx, `SELECT id FROM customers WHERE status = 'active'`)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "query failed", "")
	}
	var customerIDs []string
	for custRows.Next() {
		var id string
		if scanErr := custRows.Scan(&id); scanErr == nil {
			customerIDs = append(customerIDs, id)
		}
	}
	custRows.Close()

	result := domain.BulkInvoiceResult{
		Errors:   []domain.BulkInvoiceError{},
		Invoices: []domain.Invoice{},
	}

	for _, customerID := range customerIDs {
		// Skip if the customer already has any outstanding issued invoice.
		var hasIssued bool
		_ = h.db.QueryRow(ctx,
			`SELECT EXISTS(SELECT 1 FROM invoices WHERE customer_id = $1 AND status = 'issued')`,
			customerID).Scan(&hasIssued)
		if hasIssued {
			result.SkippedExisting++
			continue
		}

		// Load active subscriptions for this customer.
		subRows, err := h.db.Query(ctx,
			`SELECT id FROM subscriptions WHERE customer_id = $1 AND status = 'active'`,
			customerID)
		if err != nil {
			result.Errors = append(result.Errors, domain.BulkInvoiceError{CustomerID: customerID, Error: err.Error()})
			continue
		}
		var subIDs []string
		for subRows.Next() {
			var subID string
			if scanErr := subRows.Scan(&subID); scanErr == nil {
				subIDs = append(subIDs, subID)
			}
		}
		subRows.Close()

		if len(subIDs) == 0 {
			continue
		}

		// Derive this customer's period_start.
		periodStart, err := derivePeriodStart(ctx, h.db, customerID, subIDs)
		if err != nil {
			result.Errors = append(result.Errors, domain.BulkInvoiceError{CustomerID: customerID, Error: err.Error()})
			continue
		}
		periodEnd := cutoff

		// Stable idempotency key: cutoff month is the same for all customers.
		sorted := append([]string(nil), subIDs...)
		sort.Strings(sorted)
		idempKey := fmt.Sprintf("bulk_%s_%s_%s",
			customerID, strings.Join(sorted, "+"), cutoff.Format("2006-01"))

		// Skip if already created for this cutoff (idempotency).
		if _, err := getInvoiceByIdempKey(ctx, h.db, idempKey); err == nil {
			result.SkippedExisting++
			continue
		}

		// Compute billings for all subscriptions.
		billings, total, currency, apiErr := computeBillings(
			ctx, h.db, customerID, subIDs,
			periodStart.UTC().Format(time.RFC3339),
			periodEnd.UTC().Format(time.RFC3339),
		)
		if apiErr != nil {
			result.Errors = append(result.Errors, domain.BulkInvoiceError{
				CustomerID: customerID,
				Error:      apiErr.err.Message,
			})
			continue
		}

		// Skip $0 invoices.
		if total.IsZero() {
			result.SkippedZero++
			continue
		}

		inv, insertErr := insertInvoice(ctx, h.db,
			customerID, billings, total, currency,
			"manual", idempKey, periodStart, periodEnd)
		if insertErr != nil {
			result.Errors = append(result.Errors, domain.BulkInvoiceError{CustomerID: customerID, Error: insertErr.Error()})
			continue
		}

		result.Created++
		result.Invoices = append(result.Invoices, inv)
	}

	return apperr.WriteJSON(c, fiber.StatusOK, result)
}

// List handles GET /v1/invoices — optionally filtered by customer_id and/or status.
// By default (no status param) archived invoices are excluded. Pass status=archived
// to list only archived invoices, or status=all to return every status.
func (h *Handler) List(c *fiber.Ctx) error {
	customerID    := c.Query("customer_id")
	statusFilter  := c.Query("status") // "", "archived", "all", or a specific status

	query := `SELECT id, customer_id, period_start, period_end, currency, total_amount, status, source, billings, created_at
	          FROM invoices WHERE 1=1`
	args := []any{}
	argIdx := 1

	if customerID != "" {
		query += fmt.Sprintf(` AND customer_id = $%d`, argIdx)
		args = append(args, customerID)
		argIdx++
	}
	switch statusFilter {
	case "all":
		// no status clause — return everything
	case "":
		// default: hide archived
		query += fmt.Sprintf(` AND status != $%d`, argIdx)
		args = append(args, "archived")
		argIdx++
	default:
		query += fmt.Sprintf(` AND status = $%d`, argIdx)
		args = append(args, statusFilter)
		argIdx++
	}
	_ = argIdx
	query += ` ORDER BY created_at DESC`

	rows, err := h.db.Query(c.UserContext(), query, args...)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	defer rows.Close()

	var invoiceList []domain.Invoice
	for rows.Next() {
		inv, scanErr := scanInvoice(rows)
		if scanErr != nil {
			continue
		}
		invoiceList = append(invoiceList, inv)
	}
	if invoiceList == nil {
		invoiceList = []domain.Invoice{}
	}
	return apperr.WriteJSON(c, fiber.StatusOK, domain.CursorPage[domain.Invoice]{Data: invoiceList, HasMore: false})
}

// Get handles GET /v1/invoices/:id.
func (h *Handler) Get(c *fiber.Ctx) error {
	row := h.db.QueryRow(c.UserContext(),
		`SELECT id, customer_id, period_start, period_end, currency, total_amount, status, source, billings, created_at
		 FROM invoices WHERE id = $1`, c.Params("id"))
	inv, err := scanInvoice(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Invoice not found", "")
	}
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, inv)
}

// ── period derivation ─────────────────────────────────────────────────────────

// derivePeriodStart returns the period_end of the customer's most recent invoice
// (any status) as the natural start for the next billing period.
// If no invoice exists yet, it falls back to the earliest start_date among the
// provided subscription IDs so the first invoice covers usage from day one.
func derivePeriodStart(ctx context.Context, db *pgxpool.Pool, customerID string, subIDs []string) (time.Time, error) {
	var lastEnd time.Time
	err := db.QueryRow(ctx,
		`SELECT period_end FROM invoices
		 WHERE customer_id = $1
		 ORDER BY period_end DESC
		 LIMIT 1`, customerID).Scan(&lastEnd)
	if err == nil {
		return lastEnd, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, err
	}

	// No prior invoice — use earliest start_date of the included subscriptions.
	if len(subIDs) == 0 {
		return time.Time{}, errors.New("no prior invoice and no subscriptions to derive period start from")
	}
	var earliest time.Time
	for i, subID := range subIDs {
		var sd time.Time
		if scanErr := db.QueryRow(ctx,
			`SELECT start_date FROM subscriptions WHERE id = $1`, subID).Scan(&sd); scanErr != nil {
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

// ── shared helpers (used by handler and worker) ───────────────────────────────

type apiErrResult struct {
	status int
	err    domain.APIError
}

// computeBillings runs pricing.Compute for each subscription and collects results.
func computeBillings(
	ctx context.Context, db *pgxpool.Pool,
	customerID string, subscriptionIDs []string,
	periodStart, periodEnd string,
) ([]domain.InvoiceSubscriptionBilling, decimal.Decimal, string, *apiErrResult) {
	var billings []domain.InvoiceSubscriptionBilling
	total := decimal.Zero
	currency := ""

	for _, subID := range subscriptionIDs {
		calcKey := fmt.Sprintf("calc_%s_%s_%s", customerID, subID, periodStart[:7])
		result, err := pricing.Compute(ctx, db, domain.CalculateRequest{
			CustomerID:     customerID,
			SubscriptionID: subID,
			PeriodStart:    periodStart,
			PeriodEnd:      periodEnd,
			IdempotencyKey: calcKey,
		})
		if err != nil {
			code, msg := "INTERNAL_ERROR", err.Error()
			status := fiber.StatusInternalServerError
			if err.Error() == "subscription not found" || err.Error() == "plan version not found" {
				code, status = "NOT_FOUND", fiber.StatusNotFound
			}
			return nil, decimal.Zero, "", &apiErrResult{
				status: status,
				err:    domain.APIError{Code: code, Message: msg},
			}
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

// scanner is satisfied by both *pgx.Row and pgx.Rows.
type scanner interface {
	Scan(dest ...any) error
}

func scanInvoice(row scanner) (domain.Invoice, error) {
	var inv domain.Invoice
	var billingsJSON json.RawMessage
	err := row.Scan(
		&inv.ID, &inv.CustomerID,
		&inv.PeriodStart, &inv.PeriodEnd,
		&inv.Currency, &inv.TotalAmount,
		&inv.Status, &inv.Source,
		&billingsJSON, &inv.CreatedAt,
	)
	if err != nil {
		return inv, err
	}
	_ = json.Unmarshal(billingsJSON, &inv.Billings)
	if inv.Billings == nil {
		inv.Billings = []domain.InvoiceSubscriptionBilling{}
	}
	return inv, nil
}

func getInvoiceByIdempKey(ctx context.Context, db *pgxpool.Pool, key string) (domain.Invoice, error) {
	row := db.QueryRow(ctx,
		`SELECT id, customer_id, period_start, period_end, currency, total_amount, status, source, billings, created_at
		 FROM invoices WHERE idempotency_key = $1`, key)
	return scanInvoice(row)
}

// ListEvents handles GET /v1/invoices/:id/events.
func (h *Handler) ListEvents(c *fiber.Ctx) error {
	id := c.Params("id")
	rows, err := h.db.Query(c.UserContext(),
		`SELECT id, invoice_id, type, actor, metadata, created_at
		 FROM invoice_events WHERE invoice_id = $1 ORDER BY created_at ASC`, id)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	defer rows.Close()

	var events []domain.InvoiceEvent
	for rows.Next() {
		var ev domain.InvoiceEvent
		if err := rows.Scan(&ev.ID, &ev.InvoiceID, &ev.Type, &ev.Actor, &ev.Metadata, &ev.CreatedAt); err != nil {
			continue
		}
		events = append(events, ev)
	}
	if events == nil {
		events = []domain.InvoiceEvent{}
	}
	return apperr.WriteJSON(c, fiber.StatusOK, events)
}

// SendEmail handles POST /v1/invoices/:id/send-email.
// Simulates dispatching an invoice email and logs the event.
func (h *Handler) SendEmail(c *fiber.Ctx) error {
	id := c.Params("id")

	// Load invoice to verify it exists and get customer_id.
	row := h.db.QueryRow(c.UserContext(),
		`SELECT customer_id FROM invoices WHERE id = $1`, id)
	var customerID string
	if err := row.Scan(&customerID); errors.Is(err, pgx.ErrNoRows) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Invoice not found", "")
	} else if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}

	// Fetch customer name for the event metadata.
	var customerName string
	_ = h.db.QueryRow(c.UserContext(),
		`SELECT name FROM customers WHERE id = $1`, customerID).Scan(&customerName)

	_ = logEvent(c.UserContext(), h.db, id, "email_sent", "user", map[string]any{
		"customer_id":   customerID,
		"customer_name": customerName,
		"subject":       "Invoice " + id,
		"status":        "sent",
	})
	return apperr.WriteJSON(c, fiber.StatusOK, map[string]any{"status": "sent"})
}

// MarkEmailViewed handles POST /v1/invoices/:id/email-viewed.
// Called by the UI when the customer views the email preview.
func (h *Handler) MarkEmailViewed(c *fiber.Ctx) error {
	id := c.Params("id")
	var exists bool
	_ = h.db.QueryRow(c.UserContext(), `SELECT EXISTS(SELECT 1 FROM invoices WHERE id=$1)`, id).Scan(&exists)
	if !exists {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Invoice not found", "")
	}
	_ = logEvent(c.UserContext(), h.db, id, "email_viewed", "user", map[string]any{"status": "viewed"})
	return apperr.WriteJSON(c, fiber.StatusOK, map[string]any{"status": "ok"})
}

// Charge handles POST /v1/invoices/:id/charge.
func (h *Handler) Charge(c *fiber.Ctx) error {
	id  := c.Params("id")
	ctx := c.UserContext()

	// Load invoice — validate it exists and is chargeable.
	var customerID, currency, status string
	var totalAmount decimal.Decimal
	err := h.db.QueryRow(ctx,
		`SELECT customer_id, total_amount, currency, status FROM invoices WHERE id = $1`, id).
		Scan(&customerID, &totalAmount, &currency, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Invoice not found", "")
	}
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	if status != "issued" {
		return apperr.WriteError(c, fiber.StatusConflict, "INVALID_STATE",
			fmt.Sprintf("invoice is already %s", status), "")
	}

	// Delegate provider resolution, token decryption, and charging to the payments service.
	result, err := h.payments.Charge(ctx, customerID, totalAmount, currency)
	if err != nil {
		h.log.Error().Err(err).Str("invoice_id", id).Msg("charge failed")
		_ = logEvent(ctx, h.db, id, "payment_failed", "system", map[string]any{"error": err.Error()})

		switch {
		case errors.Is(err, payments.ErrNoPaymentMethod):
			return apperr.WriteError(c, fiber.StatusUnprocessableEntity, "NO_PAYMENT_METHOD", err.Error(), "")
		case errors.Is(err, payments.ErrUnsupportedProvider):
			return apperr.WriteError(c, fiber.StatusUnprocessableEntity, "UNSUPPORTED_PROVIDER", err.Error(), "")
		case errors.Is(err, payments.ErrInvalidCredentials):
			return apperr.WriteError(c, fiber.StatusUnprocessableEntity, "INVALID_CREDENTIALS", err.Error(), "")
		default:
			return apperr.WriteError(c, fiber.StatusPaymentRequired, "PAYMENT_FAILED", err.Error(), "")
		}
	}

	// Mark invoice paid and record the event.
	_, _ = h.db.Exec(ctx, `UPDATE invoices SET status = 'paid' WHERE id = $1`, id)
	_ = logEvent(ctx, h.db, id, "payment_charged", "system", map[string]any{
		"provider":                result.Provider,
		"provider_transaction_id": result.ProviderTransactionID,
		"amount":                  totalAmount.String(),
		"currency":                currency,
		"status":                  result.Status,
	})

	return apperr.WriteJSON(c, fiber.StatusOK, map[string]any{
		"status":                  "charged",
		"provider":                result.Provider,
		"provider_transaction_id": result.ProviderTransactionID,
		"amount":                  totalAmount,
		"currency":                currency,
	})
}

// Archive handles POST /v1/invoices/:id/archive.
// Transitions an invoice from issued or paid to archived.
func (h *Handler) Archive(c *fiber.Ctx) error {
	id  := c.Params("id")
	ctx := c.UserContext()

	var status string
	err := h.db.QueryRow(ctx, `SELECT status FROM invoices WHERE id = $1`, id).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Invoice not found", "")
	}
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	if status == "archived" {
		return apperr.WriteError(c, fiber.StatusConflict, "INVALID_STATE", "invoice is already archived", "")
	}

	_, err = h.db.Exec(ctx, `UPDATE invoices SET status = 'archived' WHERE id = $1`, id)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Update failed", "")
	}
	_ = logEvent(ctx, h.db, id, "archived", "user", map[string]any{"previous_status": status})

	row := h.db.QueryRow(ctx,
		`SELECT id, customer_id, period_start, period_end, currency, total_amount, status, source, billings, created_at
		 FROM invoices WHERE id = $1`, id)
	inv, err := scanInvoice(row)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Failed to return updated invoice", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, inv)
}

// ── event helpers ─────────────────────────────────────────────────────────────

func logEvent(ctx context.Context, db *pgxpool.Pool, invoiceID, eventType, actor string, meta any) error {
	metaJSON, _ := json.Marshal(meta)
	_, err := db.Exec(ctx,
		`INSERT INTO invoice_events (id, invoice_id, type, actor, metadata, created_at)
		 VALUES ($1, $2, $3, $4, $5, NOW())`,
		"iev_"+idgen.NewULID(), invoiceID, eventType, actor, metaJSON,
	)
	return err
}

func insertInvoice(
	ctx context.Context, db *pgxpool.Pool,
	customerID string,
	billings []domain.InvoiceSubscriptionBilling,
	total decimal.Decimal,
	currency, source, idempotencyKey string,
	periodStart, periodEnd time.Time,
) (domain.Invoice, error) {
	billingsJSON, _ := json.Marshal(billings)
	invID := "inv_" + idgen.NewULID()
	now := time.Now().UTC()

	_, err := db.Exec(ctx,
		`INSERT INTO invoices
		   (id, customer_id, period_start, period_end, currency, total_amount, status, source, billings, created_at, idempotency_key)
		 VALUES ($1,$2,$3,$4,$5,$6,'issued',$7,$8,$9,$10)
		 ON CONFLICT (idempotency_key) DO NOTHING`,
		invID, customerID, periodStart, periodEnd, currency, total,
		source, billingsJSON, now, idempotencyKey,
	)
	if err != nil {
		return domain.Invoice{}, err
	}

	inv := domain.Invoice{
		ID:          invID,
		CustomerID:  customerID,
		PeriodStart: periodStart,
		PeriodEnd:   periodEnd,
		Currency:    currency,
		TotalAmount: total,
		Status:      "issued",
		Source:      source,
		Billings:    billings,
		CreatedAt:   now,
	}

	_ = logEvent(ctx, db, invID, "issued", source, map[string]any{
		"total_amount": total.String(),
		"currency":     currency,
		"source":       source,
	})

	return inv, nil
}
