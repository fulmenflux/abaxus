// Package einvoicing renders issued invoices in EU e-invoice formats. The
// seller's legal details come from the project setting organization/seller;
// the customer's from the customer's metadata (see docs/einvoicing.md).
package einvoicing

import (
	"encoding/json"
	"errors"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domains/creditnotes"
	"github.com/abaxus/abaxus-api/internal/domains/customers"
	"github.com/abaxus/abaxus-api/internal/domains/invoices"
	"github.com/abaxus/abaxus-api/internal/domains/settings"
	"github.com/abaxus/abaxus-api/internal/einvoice"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog"
)

// DefaultTemplate is used when ?template= is absent.
const DefaultTemplate = "html"

// Handler serves /v1/invoice-templates and /v1/invoices/:id/render.
type Handler struct {
	invoices    invoices.InvoiceRepository
	customers   customers.CustomerRepository
	settings    settings.SettingsRepository
	creditNotes *creditnotes.Service
	log         zerolog.Logger
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{
		invoices:    invoices.NewPostgresRepository(app.DB),
		customers:   customers.NewPostgresRepository(app.DB),
		settings:    settings.NewPostgresRepository(app.DB),
		creditNotes: creditnotes.NewService(app.DB),
		log:         app.Log,
	}
}

// Templates handles GET /v1/invoice-templates.
func (h *Handler) Templates(c *fiber.Ctx) error {
	return apperr.WriteJSON(c, fiber.StatusOK, fiber.Map{"data": einvoice.List()})
}

// Render handles GET /v1/invoices/:id/render?template=ubl-peppol-bis3.
// It answers the document, or 422 listing exactly which details are missing.
func (h *Handler) Render(c *fiber.Ctx) error {
	inv, err := h.invoices.GetByID(c.UserContext(), c.Params("id"))
	if errors.Is(err, pgx.ErrNoRows) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Invoice not found", "id")
	}
	if err != nil {
		h.log.Error().Err(err).Msg("load invoice")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	return h.render(c, einvoice.FromInvoice(inv), inv.CustomerID)
}

// RenderCreditNote handles GET /v1/credit-notes/:id/render?template=… .
func (h *Handler) RenderCreditNote(c *fiber.Ctx) error {
	cn, err := h.creditNotes.Get(c.UserContext(), c.Params("id"))
	if errors.Is(err, creditnotes.ErrNotFound) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Credit note not found", "id")
	}
	if err != nil {
		h.log.Error().Err(err).Msg("load credit note")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	return h.render(c, einvoice.FromCreditNote(cn), cn.CustomerID)
}

// render builds the canonical document for a customer and writes it in the
// requested format.
func (h *Handler) render(c *fiber.Ctx, doc einvoice.Document, customerID string) error {
	ctx := c.UserContext()
	tplID := c.Query("template", DefaultTemplate)
	tpl, ok := einvoice.Get(tplID)
	if !ok {
		return apperr.WriteError(c, fiber.StatusBadRequest, "UNKNOWN_TEMPLATE",
			"No such template. GET /v1/invoice-templates lists them.", "template")
	}

	name, meta := customerID, map[string]string{}
	if cust, err := h.customers.Get(ctx, customerID); err == nil && cust != nil {
		name, meta = cust.Name, cust.Metadata
	}

	var seller einvoice.Seller
	row, err := h.settings.Get(ctx, "organization", "seller")
	switch {
	case err == nil:
		if err := json.Unmarshal(row.Settings, &seller); err != nil {
			return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Seller settings are not valid", "")
		}
	case !errors.Is(err, pgx.ErrNoRows):
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}

	canon, found := einvoice.BuildDocument(doc, name, meta, seller)
	if probs := tpl.Validate(canon, found); len(probs) > 0 {
		return c.Status(fiber.StatusUnprocessableEntity).JSON(fiber.Map{"error": fiber.Map{
			"code":     "INVOICE_INCOMPLETE",
			"message":  "The document cannot be rendered in this format until these details are fixed",
			"template": tpl.ID(),
			"problems": probs,
		}})
	}
	out, err := tpl.Render(canon)
	if err != nil {
		h.log.Error().Err(err).Msg("render invoice")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Render failed", "")
	}
	c.Set(fiber.HeaderContentType, tpl.ContentType())
	return c.Send(out)
}
