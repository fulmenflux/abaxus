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
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
	"github.com/shopspring/decimal"
)

// Handler serves /v1/invoices endpoints.
type Handler struct {
	db  *pgxpool.Pool
	log zerolog.Logger
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{db: app.DB, log: app.Log}
}

// Create handles POST /v1/invoices.
// Accepts one or more subscription IDs; each becomes a billing entry in the invoice.
func (h *Handler) Create(c *fiber.Ctx) error {
	var input domain.InvoiceInput
	if !apperr.ReadJSON(c, &input) {
		return nil
	}
	if len(input.SubscriptionIDs) == 0 || input.PeriodStart == "" || input.PeriodEnd == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"subscription_ids (non-empty), period_start, period_end are required", "")
	}

	// Stable idempotency key: sort subscription IDs so order doesn't matter.
	idempotencyKey := input.IdempotencyKey
	if idempotencyKey == "" {
		sorted := append([]string(nil), input.SubscriptionIDs...)
		sort.Strings(sorted)
		idempotencyKey = fmt.Sprintf("inv_%s_%s_%s",
			input.CustomerID, strings.Join(sorted, "+"), input.PeriodStart[:7])
	}

	// Return existing invoice on idempotency match.
	if inv, err := getInvoiceByIdempKey(c.UserContext(), h.db, idempotencyKey); err == nil {
		return apperr.WriteJSON(c, fiber.StatusOK, inv)
	}

	// Compute billing for each subscription.
	billings, total, currency, apiErr := computeBillings(
		c.UserContext(), h.db, input.CustomerID, input.SubscriptionIDs,
		input.PeriodStart, input.PeriodEnd,
	)
	if apiErr != nil {
		return c.Status(apiErr.status).JSON(domain.APIErrorResponse{Error: apiErr.err})
	}

	periodStart, _ := time.Parse(time.RFC3339, input.PeriodStart)
	periodEnd, _   := time.Parse(time.RFC3339, input.PeriodEnd)

	inv, err := insertInvoice(c.UserContext(), h.db,
		input.CustomerID, billings, total, currency,
		"manual", idempotencyKey, periodStart, periodEnd)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to create invoice", "")
	}
	return apperr.WriteJSON(c, fiber.StatusCreated, inv)
}

// List handles GET /v1/invoices — optionally filtered by customer_id.
func (h *Handler) List(c *fiber.Ctx) error {
	customerID := c.Query("customer_id")

	query := `SELECT id, customer_id, period_start, period_end, currency, total_amount, status, source, billings, created_at
	          FROM invoices WHERE 1=1`
	args := []any{}
	if customerID != "" {
		query += ` AND customer_id = $1`
		args = append(args, customerID)
	}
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
// Simulates charging the customer's billing provider and logs the event.
func (h *Handler) Charge(c *fiber.Ctx) error {
	id := c.Params("id")

	// Load invoice.
	invRow := h.db.QueryRow(c.UserContext(),
		`SELECT customer_id, total_amount, currency FROM invoices WHERE id = $1`, id)
	var customerID, currency string
	var totalAmount decimal.Decimal
	if err := invRow.Scan(&customerID, &totalAmount, &currency); errors.Is(err, pgx.ErrNoRows) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Invoice not found", "")
	} else if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}

	// Fetch customer billing provider.
	var provider string
	_ = h.db.QueryRow(c.UserContext(),
		`SELECT billing_provider FROM customers WHERE id = $1`, customerID).Scan(&provider)
	if provider == "" {
		provider = "unknown"
	}

	_ = logEvent(c.UserContext(), h.db, id, "payment_charged", "user", map[string]any{
		"provider":  provider,
		"amount":    totalAmount.String(),
		"currency":  currency,
		"status":    "simulated",
	})
	return apperr.WriteJSON(c, fiber.StatusOK, map[string]any{
		"status":   "charged",
		"provider": provider,
		"amount":   totalAmount,
		"currency": currency,
	})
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
