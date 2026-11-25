// Package apikeys handles API key creation and listing.
package apikeys

import (
	"crypto/rand"
	"encoding/hex"
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/gofiber/fiber/v2"
)

// Handler serves /v1/api-keys.
type Handler struct {
	repo  APIKeyRepository
	audit *audit.Writer
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{repo: NewPostgresRepository(app.DB), audit: app.Audit}
}

// Create handles POST /v1/api-keys.
func (h *Handler) Create(c *fiber.Ctx) error {
	var input domain.APIKeyCreateInput
	if !apperr.ReadJSON(c, &input) {
		return nil
	}
	prefix := ""
	switch input.KeyType {
	case "secret":
		prefix = config.APIKeyPrefixSecret
	case "publishable":
		prefix = config.APIKeyPrefixPublishable
	case "read":
		prefix = config.APIKeyPrefixReadOnly
	default:
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"key_type must be 'secret', 'publishable' or 'read'", "key_type")
	}

	rawBytes := make([]byte, 32)
	if _, err := rand.Read(rawBytes); err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to generate key", "")
	}
	rawKey := prefix + hex.EncodeToString(rawBytes)
	hash := idgen.HashKey(rawKey)
	id := idgen.NewULID()

	projectID := middleware.ProjectIDFromContext(c.UserContext())
	if projectID == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"API keys belong to a project: select one (X-Project-ID header)", "project_id")
	}
	if err := h.repo.Insert(c.UserContext(), id, input.Name, prefix, hash, input.KeyType, projectID); err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to store key", "")
	}

	resp := domain.APIKeyCreateResponse{
		APIKey: domain.APIKey{
			ID: id, Name: input.Name, Prefix: prefix,
			KeyType: input.KeyType, Active: true, CreatedAt: time.Now().UTC(),
		},
		RawKey: rawKey,
	}
	h.audit.LogCtx(c.UserContext(), "api_key.created", "api_key", id, map[string]any{
		"name":     input.Name,
		"key_type": input.KeyType,
	})
	return apperr.WriteJSON(c, fiber.StatusCreated, resp)
}

// List handles GET /v1/api-keys.
func (h *Handler) List(c *fiber.Ctx) error {
	projectID := middleware.ProjectIDFromContext(c.UserContext())
	keys, err := h.repo.List(c.UserContext(), projectID)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, map[string]any{"data": keys})
}
