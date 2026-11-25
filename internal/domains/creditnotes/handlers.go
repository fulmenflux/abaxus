package creditnotes

import (
	"errors"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// Handler serves credit note endpoints.
type Handler struct {
	svc   *Service
	log   zerolog.Logger
	audit *audit.Writer
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{svc: NewService(app.DB), log: app.Log, audit: app.Audit}
}

// Create handles POST /v1/invoices/:id/credit-notes.
func (h *Handler) Create(c *fiber.Ctx) error {
	var in domain.CreditNoteInput
	if !apperr.ReadJSON(c, &in) {
		return nil
	}
	cn, err := h.svc.Create(c.UserContext(), c.Params("id"), in)
	switch {
	case errors.Is(err, ErrInvoiceNotFound):
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Invoice not found", "id")
	case errors.Is(err, ErrExceeds):
		return apperr.WriteError(c, fiber.StatusConflict, "CREDIT_EXCEEDS_INVOICE", err.Error(), "amount")
	case errors.Is(err, ErrNotCreditable):
		return apperr.WriteError(c, fiber.StatusConflict, "INVOICE_NOT_CREDITABLE", err.Error(), "")
	case err != nil && (err.Error() == "reason is required" || err.Error() == "amount must be a number greater than zero"):
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", err.Error(), "")
	case err != nil:
		h.log.Error().Err(err).Msg("create credit note")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Failed to create the credit note", "")
	}
	h.audit.LogCtx(c.UserContext(), "credit_note.issued", "credit_note", cn.ID, map[string]any{
		"number": cn.Number, "invoice": cn.InvoiceNumber, "amount": cn.NetAmount.String(), "reason": cn.Reason,
	})
	return apperr.WriteJSON(c, fiber.StatusCreated, cn)
}

// List handles GET /v1/invoices/:id/credit-notes.
func (h *Handler) List(c *fiber.Ctx) error {
	list, err := h.svc.ListForInvoice(c.UserContext(), c.Params("id"))
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, fiber.Map{"data": list})
}
