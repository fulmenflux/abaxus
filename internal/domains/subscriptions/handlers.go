// Package subscriptions handles subscription creation, listing, and updates.
package subscriptions

import (
	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// Handler serves /v1/subscriptions endpoints.
type Handler struct {
	svc   SubscriptionService
	log   zerolog.Logger
	audit *audit.Writer
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	repo := NewPostgresRepository(app.DB)
	svc := newSubscriptionService(repo, app.Audit, app.Log)
	return &Handler{svc: svc, log: app.Log, audit: app.Audit}
}

// Create handles POST /v1/subscriptions.
func (h *Handler) Create(c *fiber.Ctx) error {
	var input domain.SubscriptionInput
	if !apperr.ReadJSON(c, &input) {
		return nil
	}
	sub, err := h.svc.Create(c.UserContext(), input)
	if err != nil {
		return writeSubError(c, err)
	}
	return apperr.WriteJSON(c, fiber.StatusCreated, sub)
}

// List handles GET /v1/subscriptions.
func (h *Handler) List(c *fiber.Ctx) error {
	subs, err := h.svc.List(c.UserContext(), c.Query("customer_id"))
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	if subs == nil {
		subs = []domain.Subscription{}
	}
	return apperr.WriteJSON(c, fiber.StatusOK, domain.CursorPage[domain.Subscription]{Data: subs, HasMore: false})
}

// Update handles PATCH /v1/subscriptions/:id.
func (h *Handler) Update(c *fiber.Ctx) error {
	id := c.Params("id")
	var patch domain.SubscriptionPatch
	if !apperr.ReadJSON(c, &patch) {
		return nil
	}
	updated, err := h.svc.Update(c.UserContext(), id, patch)
	if err != nil {
		return writeSubError(c, err)
	}
	return apperr.WriteJSON(c, fiber.StatusOK, updated)
}

func writeSubError(c *fiber.Ctx, err error) error {
	if apiErr, ok := err.(*domain.APIError); ok {
		switch apiErr.Code {
		case "NOT_FOUND":
			return apperr.WriteError(c, fiber.StatusNotFound, apiErr.Code, apiErr.Message, apiErr.Field)
		case "VALIDATION_ERROR":
			return apperr.WriteError(c, fiber.StatusBadRequest, apiErr.Code, apiErr.Message, apiErr.Field)
		case "INVALID_STATUS_TRANSITION":
			return apperr.WriteError(c, fiber.StatusUnprocessableEntity, apiErr.Code, apiErr.Message, apiErr.Field)
		case "DUPLICATE_SUBSCRIPTION":
			return apperr.WriteError(c, fiber.StatusConflict, apiErr.Code, apiErr.Message, apiErr.Field)
		case "CONFLICT":
			return apperr.WriteError(c, fiber.StatusConflict, apiErr.Code, apiErr.Message, apiErr.Field)
		}
	}
	return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "database error", "")
}
