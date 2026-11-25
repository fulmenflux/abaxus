package webhooks

import (
	"crypto/rand"
	"encoding/hex"
	"strconv"
	"strings"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/encryption"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/middleware"
	core "github.com/abaxus/abaxus-api/internal/webhooks"
	"github.com/gofiber/fiber/v2"
)

// Handler serves /v1/webhooks endpoints. The subscription/delivery storage
// and dispatch logic lives in internal/webhooks (aliased core here) — this
// package is just the HTTP layer, split out so container.App can hold a
// *core.Writer field without an import cycle back into this package.
type Handler struct {
	repo   core.WebhookRepository
	encKey string
	audit  *audit.Writer
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{repo: core.NewPostgresRepository(app.DB), encKey: app.Cfg.Security.EncryptionKey, audit: app.Audit}
}

// Create handles POST /v1/webhooks/subscriptions.
func (h *Handler) Create(c *fiber.Ctx) error {
	var input domain.WebhookSubscriptionInput
	if !apperr.ReadJSON(c, &input) {
		return nil
	}
	if !strings.HasPrefix(input.URL, "http://") && !strings.HasPrefix(input.URL, "https://") {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"url must be an http(s) URL", "url")
	}
	if len(input.EventTypes) == 0 {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			`event_types must include at least one type (or "*" for all)`, "event_types")
	}

	rawSecret := make([]byte, 32)
	if _, err := rand.Read(rawSecret); err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to generate signing secret", "")
	}
	secret := hex.EncodeToString(rawSecret)
	secretEnc, err := encryption.Encrypt(h.encKey, []byte(secret))
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to store signing secret", "")
	}

	sub := domain.WebhookSubscription{
		ID:         "wh_" + idgen.NewULID(),
		URL:        input.URL,
		EventTypes: input.EventTypes,
		Active:     true,
	}
	projectID := middleware.ProjectIDFromContext(c.UserContext())
	if projectID == "" {
		projectID = "proj_default"
	}
	if err := h.repo.InsertSubscription(c.UserContext(), projectID, sub, secretEnc); err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to create subscription", "")
	}

	h.audit.LogCtx(c.UserContext(), "webhook.subscription.created", "webhook_subscription", sub.ID, map[string]any{
		"url": sub.URL, "event_types": sub.EventTypes,
	})
	return apperr.WriteJSON(c, fiber.StatusCreated, domain.WebhookSubscriptionCreateResponse{
		WebhookSubscription: sub,
		Secret:              secret,
	})
}

// List handles GET /v1/webhooks/subscriptions.
func (h *Handler) List(c *fiber.Ctx) error {
	projectID := middleware.ProjectIDFromContext(c.UserContext())
	if projectID == "" {
		projectID = "proj_default"
	}
	items, err := h.repo.ListSubscriptions(c.UserContext(), projectID)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	if items == nil {
		items = []domain.WebhookSubscription{}
	}
	return apperr.WriteJSON(c, fiber.StatusOK, domain.CursorPage[domain.WebhookSubscription]{Data: items, HasMore: false})
}

// Delete handles DELETE /v1/webhooks/subscriptions/:id.
func (h *Handler) Delete(c *fiber.Ctx) error {
	projectID := middleware.ProjectIDFromContext(c.UserContext())
	if projectID == "" {
		projectID = "proj_default"
	}
	found, err := h.repo.DeleteSubscription(c.UserContext(), projectID, c.Params("id"))
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Delete failed", "")
	}
	if !found {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Subscription not found", "id")
	}
	h.audit.LogCtx(c.UserContext(), "webhook.subscription.deleted", "webhook_subscription", c.Params("id"), nil)
	return apperr.WriteJSON(c, fiber.StatusOK, map[string]string{"status": "deleted"})
}

// ListDeliveries handles GET /v1/webhooks/subscriptions/:id/deliveries.
func (h *Handler) ListDeliveries(c *fiber.Ctx) error {
	limit := 50
	if l := c.Query("limit"); l != "" {
		if n, err := strconv.Atoi(l); err == nil && n > 0 && n <= 200 {
			limit = n
		}
	}
	items, err := h.repo.ListDeliveries(c.UserContext(), c.Params("id"), limit)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	if items == nil {
		items = []domain.WebhookDelivery{}
	}
	return apperr.WriteJSON(c, fiber.StatusOK, domain.CursorPage[domain.WebhookDelivery]{Data: items, HasMore: false})
}
