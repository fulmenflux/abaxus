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
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Handler serves /v1/api-keys.
type Handler struct {
	db    *pgxpool.Pool
	audit *audit.Writer
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{db: app.DB, audit: app.Audit}
}

// Create handles POST /v1/api-keys.
func (h *Handler) Create(c *fiber.Ctx) error {
	var input domain.APIKeyCreateInput
	if !apperr.ReadJSON(c, &input) {
		return nil
	}
	if input.KeyType != "publishable" && input.KeyType != "secret" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"key_type must be 'publishable' or 'secret'", "key_type")
	}

	prefix := config.APIKeyPrefixSecret
	if input.KeyType == "publishable" {
		prefix = config.APIKeyPrefixPublishable
	}

	rawBytes := make([]byte, 32)
	if _, err := rand.Read(rawBytes); err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to generate key", "")
	}
	rawKey := prefix + hex.EncodeToString(rawBytes)
	hash := idgen.HashKey(rawKey)
	id := idgen.NewULID()

	_, err := h.db.Exec(c.UserContext(),
		`INSERT INTO api_keys (id, name, prefix, key_hash, key_type) VALUES ($1,$2,$3,$4,$5)`,
		id, input.Name, prefix, hash, input.KeyType,
	)
	if err != nil {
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
	h.audit.Log("api_key.created", "api_key", id, map[string]any{
		"name":     input.Name,
		"key_type": input.KeyType,
	})
	return apperr.WriteJSON(c, fiber.StatusCreated, resp)
}

// List handles GET /v1/api-keys.
func (h *Handler) List(c *fiber.Ctx) error {
	rows, err := h.db.Query(c.UserContext(),
		`SELECT id, name, prefix, key_type, active, created_at
		 FROM api_keys ORDER BY created_at DESC`,
	)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Query failed", "")
	}
	defer rows.Close()

	var keys []domain.APIKey
	for rows.Next() {
		var k domain.APIKey
		if err := rows.Scan(&k.ID, &k.Name, &k.Prefix, &k.KeyType, &k.Active, &k.CreatedAt); err != nil {
			continue
		}
		keys = append(keys, k)
	}
	return apperr.WriteJSON(c, fiber.StatusOK, map[string]any{"data": keys})
}
