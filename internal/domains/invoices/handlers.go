// Package invoices handles invoice creation and listing.
package invoices

import (
	"context"
	"errors"
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/pricing"
	"github.com/abaxus/abaxus-api/internal/domains/wallets"
	"github.com/abaxus/abaxus-api/internal/payments"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog"
)

// Handler serves /v1/invoices endpoints.
type Handler struct {
	svc InvoiceService
	log zerolog.Logger
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	repo := NewPostgresRepository(app.DB)
	calc := Calculator(func(ctx context.Context, req domain.CalculateRequest) (*domain.CalculationResult, error) {
		return pricing.Compute(ctx, app.DB, req)
	})
	svc := newInvoiceService(repo, calc, payments.NewService(app.DB, app.Cfg.Security.EncryptionKey, payments.DefaultRegistry()), wallets.NewService(app.DB), app.Log)
	return &Handler{svc: svc, log: app.Log}
}

// Create handles POST /v1/invoices.
func (h *Handler) Create(c *fiber.Ctx) error {
	var input domain.InvoiceInput
	if !apperr.ReadJSON(c, &input) {
		return nil
	}
	inv, err := h.svc.Create(c.UserContext(), input)
	if err != nil {
		return writeInvoiceError(c, err)
	}
	return apperr.WriteJSON(c, fiber.StatusCreated, inv)
}

// BulkCreate handles POST /v1/invoices/bulk.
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
	result, err := h.svc.BulkCreate(c.UserContext(), cutoff)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", err.Error(), "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, result)
}

// List handles GET /v1/invoices.
func (h *Handler) List(c *fiber.Ctx) error {
	list, err := h.svc.List(c.UserContext(), c.Query("customer_id"), c.Query("status"))
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	if list == nil {
		list = []domain.Invoice{}
	}
	return apperr.WriteJSON(c, fiber.StatusOK, domain.CursorPage[domain.Invoice]{Data: list, HasMore: false})
}

// Get handles GET /v1/invoices/:id.
func (h *Handler) Get(c *fiber.Ctx) error {
	inv, err := h.svc.Get(c.UserContext(), c.Params("id"))
	if err != nil {
		if err == pgx.ErrNoRows {
			return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Invoice not found", "")
		}
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, inv)
}

// ListEvents handles GET /v1/invoices/:id/events.
func (h *Handler) ListEvents(c *fiber.Ctx) error {
	events, err := h.svc.ListEvents(c.UserContext(), c.Params("id"))
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	if events == nil {
		events = []domain.InvoiceEvent{}
	}
	return apperr.WriteJSON(c, fiber.StatusOK, events)
}

// SendEmail handles POST /v1/invoices/:id/send-email.
func (h *Handler) SendEmail(c *fiber.Ctx) error {
	if err := h.svc.SendEmail(c.UserContext(), c.Params("id")); err != nil {
		return writeInvoiceError(c, err)
	}
	return apperr.WriteJSON(c, fiber.StatusOK, map[string]any{"status": "sent"})
}

// MarkEmailViewed handles POST /v1/invoices/:id/email-viewed.
func (h *Handler) MarkEmailViewed(c *fiber.Ctx) error {
	if err := h.svc.MarkEmailViewed(c.UserContext(), c.Params("id")); err != nil {
		return writeInvoiceError(c, err)
	}
	return apperr.WriteJSON(c, fiber.StatusOK, map[string]any{"status": "ok"})
}

// Charge handles POST /v1/invoices/:id/charge.
func (h *Handler) Charge(c *fiber.Ctx) error {
	result, err := h.svc.Charge(c.UserContext(), c.Params("id"))
	if err != nil {
		if apiErr, ok := err.(*domain.APIError); ok {
			switch apiErr.Code {
			case "NOT_FOUND":
				return apperr.WriteError(c, fiber.StatusNotFound, apiErr.Code, apiErr.Message, "")
			case "INVALID_STATE":
				return apperr.WriteError(c, fiber.StatusConflict, apiErr.Code, apiErr.Message, "")
			}
		}
		// Payments errors — map the sentinel errors.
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
	return apperr.WriteJSON(c, fiber.StatusOK, map[string]any{
		"status":                  "charged",
		"provider":                result.Provider,
		"provider_transaction_id": result.ProviderTransactionID,
		"amount":                  result.Amount,
		"currency":                result.Currency,
	})
}

// Archive handles POST /v1/invoices/:id/archive.
func (h *Handler) Archive(c *fiber.Ctx) error {
	inv, err := h.svc.Archive(c.UserContext(), c.Params("id"))
	if err != nil {
		return writeInvoiceError(c, err)
	}
	return apperr.WriteJSON(c, fiber.StatusOK, inv)
}

func writeInvoiceError(c *fiber.Ctx, err error) error {
	if apiErr, ok := err.(*domain.APIError); ok {
		switch apiErr.Code {
		case "NOT_FOUND":
			return apperr.WriteError(c, fiber.StatusNotFound, apiErr.Code, apiErr.Message, "")
		case "VALIDATION_ERROR":
			return apperr.WriteError(c, fiber.StatusBadRequest, apiErr.Code, apiErr.Message, apiErr.Field)
		case "UNPROCESSABLE":
			return apperr.WriteError(c, fiber.StatusUnprocessableEntity, apiErr.Code, apiErr.Message, "")
		case "INVALID_STATE":
			return apperr.WriteError(c, fiber.StatusConflict, apiErr.Code, apiErr.Message, "")
		}
	}
	return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "operation failed", "")
}
