package wallets

import (
	"context"
	"errors"
	"strings"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
	"github.com/shopspring/decimal"
)

// Handler serves /v1/wallets.
type Handler struct {
	svc   *Service
	log   zerolog.Logger
	audit *audit.Writer
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{svc: NewService(app.DB), log: app.Log, audit: app.Audit}
}

type postingBody struct {
	Amount    string `json:"amount"`
	Currency  string `json:"currency"`
	Reference string `json:"reference"`
	Note      string `json:"note"`
}

// Get handles GET /v1/wallets/:customer_id.
func (h *Handler) Get(c *fiber.Ctx) error {
	w, err := h.svc.Get(c.UserContext(), c.Params("customer_id"), 50)
	if errors.Is(err, ErrCustomerNotFound) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Customer not found", "customer_id")
	}
	if err != nil {
		h.log.Error().Err(err).Msg("get wallet")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, w)
}

// Grant handles POST /v1/wallets/:customer_id/grant.
func (h *Handler) Grant(c *fiber.Ctx) error { return h.post(c, "wallet.granted", h.svc.Grant) }

// Debit handles POST /v1/wallets/:customer_id/debit. 402 when the balance is too small.
func (h *Handler) Debit(c *fiber.Ctx) error { return h.post(c, "wallet.debited", h.svc.Debit) }

func (h *Handler) post(c *fiber.Ctx, auditEvent string, do func(ctx context.Context, customer string, p Posting) (Entry, bool, error)) error {
	var b postingBody
	if !apperr.ReadJSON(c, &b) {
		return nil
	}
	amount, err := decimal.NewFromString(strings.TrimSpace(b.Amount))
	if err != nil || !amount.IsPositive() {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "amount must be a number greater than zero", "amount")
	}
	customer := c.Params("customer_id")
	e, idem, err := do(c.UserContext(), customer, Posting{Amount: amount, Currency: b.Currency, Reference: b.Reference, Note: b.Note})
	switch {
	case errors.Is(err, ErrCustomerNotFound):
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Customer not found", "customer_id")
	case errors.Is(err, ErrInsufficient):
		return apperr.WriteError(c, fiber.StatusPaymentRequired, "INSUFFICIENT_BALANCE", "Balance is smaller than the amount", "amount")
	case errors.Is(err, ErrReferenceReused):
		return apperr.WriteError(c, fiber.StatusConflict, "IDEMPOTENCY_CONFLICT", err.Error(), "reference")
	case errors.Is(err, ErrCurrency):
		return apperr.WriteError(c, fiber.StatusConflict, "CURRENCY_MISMATCH", err.Error(), "currency")
	case err != nil:
		h.log.Error().Err(err).Msg("post wallet entry")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Failed to post entry", "")
	}
	if !idem {
		h.audit.LogCtx(c.UserContext(), auditEvent, "wallet", customer, map[string]any{"amount": e.Amount.String(), "currency": e.Currency, "reference": e.Reference})
	}
	status := fiber.StatusCreated
	if idem {
		status = fiber.StatusOK
	}
	return apperr.WriteJSON(c, status, fiber.Map{"entry": e, "idempotent": idem})
}
