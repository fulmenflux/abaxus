package customers

import (
	"io"
	"strconv"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/payments"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog"
)

// Handler serves /v1/customers endpoints.
type Handler struct {
	svc         CustomerService
	log         zerolog.Logger
	audit       *audit.Writer
	paymentsSvc *payments.Service
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	repo := NewPostgresRepository(app.DB)
	svc := newCustomerService(repo, app.Cfg.Security.EncryptionKey)
	return &Handler{
		svc:         svc,
		log:         app.Log,
		audit:       app.Audit,
		paymentsSvc: app.PaymentsSvc,
	}
}

// Create handles POST /v1/customers.
func (h *Handler) Create(c *fiber.Ctx) error {
	var input domain.CustomerInput
	if !apperr.ReadJSON(c, &input) {
		return nil
	}
	detail, err := h.svc.Create(c.UserContext(), input)
	if err != nil {
		return writeServiceError(c, err, h.log)
	}
	h.audit.LogCtx(c.UserContext(), "customer.created", "customer", detail.ID, map[string]any{
		"name":     input.Name,
		"provider": input.BillingProvider,
	})
	return apperr.WriteJSON(c, fiber.StatusCreated, detail)
}

// List handles GET /v1/customers.
func (h *Handler) List(c *fiber.Ctx) error {
	limit := 20
	if l := c.Query("limit"); l != "" {
		if n, err := strconv.Atoi(l); err == nil && n > 0 && n <= 100 {
			limit = n
		}
	}
	resp, err := h.svc.List(c.UserContext(), CustomerListFilter{
		After:  c.Query("after"),
		Status: c.Query("status"),
		Limit:  limit,
	})
	if err != nil {
		h.log.Error().Err(err).Msg("list customers")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, resp)
}

// Get handles GET /v1/customers/:id.
func (h *Handler) Get(c *fiber.Ctx) error {
	detail, err := h.svc.Get(c.UserContext(), c.Params("id"))
	if err != nil {
		h.log.Error().Err(err).Str("id", c.Params("id")).Msg("get customer")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	if detail == nil {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "customer not found", "id")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, detail)
}

// Update handles PATCH /v1/customers/:id.
func (h *Handler) Update(c *fiber.Ctx) error {
	id := c.Params("id")
	var patch domain.CustomerPatch
	if !apperr.ReadJSON(c, &patch) {
		return nil
	}
	detail, prevStatus, err := h.svc.Update(c.UserContext(), id, patch)
	if err != nil {
		return writeServiceError(c, err, h.log)
	}
	if detail == nil {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "customer not found", "id")
	}
	if patch.Status != nil && *patch.Status != prevStatus {
		h.audit.LogCtx(c.UserContext(), "customer.status_changed", "customer", id, map[string]any{
			"from": prevStatus,
			"to":   *patch.Status,
		})
	} else {
		h.audit.LogCtx(c.UserContext(), "customer.updated", "customer", id, nil)
	}
	return apperr.WriteJSON(c, fiber.StatusOK, detail)
}

// Delete handles DELETE /v1/customers/:id.
func (h *Handler) Delete(c *fiber.Ctx) error {
	id := c.Params("id")
	found, err := h.svc.Delete(c.UserContext(), id)
	if err != nil {
		h.log.Error().Err(err).Msg("delete customer")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	if !found {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "customer not found", "id")
	}
	h.audit.LogCtx(c.UserContext(), "customer.deleted", "customer", id, nil)
	return c.SendStatus(fiber.StatusNoContent)
}

// UpsertPaymentMethod handles POST /v1/customers/:id/payment-methods.
func (h *Handler) UpsertPaymentMethod(c *fiber.Ctx) error {
	id := c.Params("id")
	var pm domain.PaymentMethodInput
	if !apperr.ReadJSON(c, &pm) {
		return nil
	}
	result, err := h.svc.UpsertPaymentMethod(c.UserContext(), id, pm)
	if err != nil {
		return writeServiceError(c, err, h.log)
	}
	h.audit.LogCtx(c.UserContext(), "customer.payment_method_replaced", "customer", id, map[string]any{
		"provider": pm.Provider,
		"type":     pm.Type,
	})
	return apperr.WriteJSON(c, fiber.StatusOK, result)
}

// UploadLogo handles PUT /v1/customers/:id/logo.
func (h *Handler) UploadLogo(c *fiber.Ctx) error {
	id := c.Params("id")

	fh, err := c.FormFile("logo")
	if err != nil {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"multipart field 'logo' is required", "logo")
	}
	const maxLogoSize = 2 * 1024 * 1024
	if fh.Size > maxLogoSize {
		return apperr.WriteError(c, fiber.StatusRequestEntityTooLarge, "FILE_TOO_LARGE",
			"logo must be <= 2 MB", "logo")
	}
	ct := fh.Header.Get("Content-Type")
	if ct == "" {
		ct = "image/png"
	}
	allowed := map[string]bool{
		"image/png": true, "image/jpeg": true, "image/gif": true,
		"image/webp": true, "image/svg+xml": true,
	}
	if !allowed[ct] {
		return apperr.WriteError(c, fiber.StatusUnprocessableEntity, "VALIDATION_ERROR",
			"content-type must be image/png, image/jpeg, image/gif, image/webp, or image/svg+xml", "logo")
	}

	f, err := fh.Open()
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"failed to open uploaded file", "")
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(f)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"failed to read uploaded file", "")
	}

	logoURL, err := h.svc.UploadLogo(c.UserContext(), id, ct, data)
	if err != nil {
		return writeServiceError(c, err, h.log)
	}
	h.audit.LogCtx(c.UserContext(), "customer.logo_uploaded", "customer", id, nil)
	return apperr.WriteJSON(c, fiber.StatusOK, domain.CustomerLogoResponse{LogoURL: logoURL})
}

// DeleteLogo handles DELETE /v1/customers/:id/logo.
func (h *Handler) DeleteLogo(c *fiber.Ctx) error {
	id := c.Params("id")
	found, err := h.svc.DeleteLogo(c.UserContext(), id)
	if err != nil {
		h.log.Error().Err(err).Msg("delete customer logo")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	if !found {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "no logo found for this customer", "id")
	}
	h.audit.LogCtx(c.UserContext(), "customer.logo_deleted", "customer", id, nil)
	return c.SendStatus(fiber.StatusNoContent)
}

// AdyenSession handles POST /v1/customers/:id/adyen-session.
func (h *Handler) AdyenSession(c *fiber.Ctx) error {
	id := c.Params("id")
	if id == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "customer id is required", "id")
	}
	returnURL := c.Query("return_url", "https://localhost")
	currency := c.Query("currency", "USD")

	result, err := h.paymentsSvc.CreateSession(c.UserContext(), id, returnURL, currency)
	if err != nil {
		h.log.Warn().Err(err).Str("customer_id", id).Msg("create adyen session")
		return apperr.WriteError(c, fiber.StatusUnprocessableEntity, "ADYEN_ERROR", err.Error(), "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, result)
}

// AdyenSessionComplete handles POST /v1/customers/:id/adyen-session/complete.
func (h *Handler) AdyenSessionComplete(c *fiber.Ctx) error {
	id := c.Params("id")
	ctx := c.UserContext()

	exists, err := h.svc.Get(ctx, id)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	if exists == nil {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "customer not found", "id")
	}

	stored, err := h.paymentsSvc.FetchStoredMethod(ctx, id)
	if err != nil {
		h.log.Warn().Err(err).Str("customer_id", id).Msg("fetch adyen stored method")
		return apperr.WriteError(c, fiber.StatusBadGateway, "ADYEN_ERROR", err.Error(), "")
	}

	result, err := h.svc.UpsertAdyenPaymentMethod(ctx, id,
		stored.ProviderMethodReference, id,
		stored.Brand, stored.Last4,
		stored.ExpiryMonth, stored.ExpiryYear,
	)
	if err != nil {
		h.log.Error().Err(err).Msg("upsert adyen payment method")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", err.Error(), "")
	}

	h.audit.LogCtx(c.UserContext(), "customer.payment_method_replaced", "customer", id, map[string]any{
		"provider": "adyen",
		"type":     "card",
	})
	return apperr.WriteJSON(c, fiber.StatusOK, result)
}

// ServeLogo handles GET /customers/:id/logo — public, no auth required.
func (h *Handler) ServeLogo(c *fiber.Ctx) error {
	contentType, data, err := h.svc.GetLogo(c.UserContext(), c.Params("id"))
	if err != nil {
		if err == pgx.ErrNoRows {
			return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "no logo found", "id")
		}
		h.log.Error().Err(err).Msg("serve customer logo")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	c.Set("Content-Type", contentType)
	c.Set("Cache-Control", "public, max-age=86400")
	return c.Send(data)
}

// writeServiceError maps domain APIErrors and plain errors to HTTP responses.
func writeServiceError(c *fiber.Ctx, err error, log zerolog.Logger) error {
	if apiErr, ok := err.(*domain.APIError); ok {
		switch apiErr.Code {
		case "VALIDATION_ERROR":
			return apperr.WriteError(c, fiber.StatusUnprocessableEntity, apiErr.Code, apiErr.Message, apiErr.Field)
		case "CONFLICT":
			return apperr.WriteError(c, fiber.StatusConflict, apiErr.Code, apiErr.Message, apiErr.Field)
		case "NOT_FOUND":
			return apperr.WriteError(c, fiber.StatusNotFound, apiErr.Code, apiErr.Message, apiErr.Field)
		case "INVALID_STATUS_TRANSITION":
			return apperr.WriteError(c, fiber.StatusUnprocessableEntity, apiErr.Code, apiErr.Message, apiErr.Field)
		}
	}
	log.Error().Err(err).Msg("customer service error")
	return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
}
