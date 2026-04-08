// Package auditlogs exposes the centralized audit log over HTTP.
package auditlogs

import (
	"strconv"
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// Handler serves GET /v1/audit-logs.
type Handler struct {
	repo AuditLogRepository
	log  zerolog.Logger
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{repo: NewPostgresRepository(app.DB), log: app.Log}
}

// List handles GET /v1/audit-logs.
func (h *Handler) List(c *fiber.Ctx) error {
	ctx := c.UserContext()

	limit := 50
	if l := c.Query("limit"); l != "" {
		if n, err := strconv.Atoi(l); err == nil && n > 0 && n <= 200 {
			limit = n
		}
	}

	f := AuditLogFilter{
		EventType:  c.Query("event_type"),
		EntityType: c.Query("entity_type"),
		EntityID:   c.Query("entity_id"),
		Limit:      limit,
	}

	if v := c.Query("from"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "from must be ISO8601", "from")
		}
		f.From = &t
	}
	if v := c.Query("to"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "to must be ISO8601", "to")
		}
		f.To = &t
	}
	if cursor := c.Query("cursor"); cursor != "" {
		ct, cid, err := h.repo.GetCursorPosition(ctx, cursor)
		if err == nil {
			f.CursorTime = &ct
			f.CursorID = cid
		}
	}

	items, err := h.repo.List(ctx, f)
	if err != nil {
		h.log.Error().Err(err).Msg("list audit logs")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	hasMore := len(items) > limit
	if hasMore {
		items = items[:limit]
	}
	var nextCursor *string
	if hasMore && len(items) > 0 {
		last := items[len(items)-1].ID
		nextCursor = &last
	}
	if items == nil {
		items = []domain.AuditLog{}
	}

	type response struct {
		Data       []domain.AuditLog `json:"data"`
		HasMore    bool              `json:"has_more"`
		NextCursor *string           `json:"next_cursor,omitempty"`
	}
	return apperr.WriteJSON(c, fiber.StatusOK, response{
		Data:       items,
		HasMore:    hasMore,
		NextCursor: nextCursor,
	})
}