// Package auditlogs exposes the centralized audit log over HTTP.
package auditlogs

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// Handler serves GET /v1/audit-logs.
type Handler struct {
	db  *pgxpool.Pool
	log zerolog.Logger
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{db: app.DB, log: app.Log}
}

// List handles GET /v1/audit-logs.
//
// Query params:
//   - event_type  — filter by event type (exact, e.g. "customer.created")
//   - entity_type — filter by entity type (e.g. "customer")
//   - entity_id   — filter by entity id
//   - from        — ISO8601 lower bound on created_at (inclusive)
//   - to          — ISO8601 upper bound on created_at (inclusive)
//   - limit       — page size 1–200, default 50
//   - cursor      — last id from previous page (keyset pagination)
func (h *Handler) List(c *fiber.Ctx) error {
	ctx := c.UserContext()

	limit := 50
	if l := c.Query("limit"); l != "" {
		if n, err := strconv.Atoi(l); err == nil && n > 0 && n <= 200 {
			limit = n
		}
	}

	whereClauses := []string{}
	args := []any{}
	idx := 1

	if v := c.Query("event_type"); v != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("event_type = $%d", idx))
		args = append(args, v)
		idx++
	}
	if v := c.Query("entity_type"); v != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("entity_type = $%d", idx))
		args = append(args, v)
		idx++
	}
	if v := c.Query("entity_id"); v != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("entity_id = $%d", idx))
		args = append(args, v)
		idx++
	}
	if v := c.Query("from"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
				"from must be ISO8601", "from")
		}
		whereClauses = append(whereClauses, fmt.Sprintf("created_at >= $%d", idx))
		args = append(args, t)
		idx++
	}
	if v := c.Query("to"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
				"to must be ISO8601", "to")
		}
		whereClauses = append(whereClauses, fmt.Sprintf("created_at <= $%d", idx))
		args = append(args, t)
		idx++
	}
	if cursor := c.Query("cursor"); cursor != "" {
		// Keyset by (created_at, id) so that rows inserted in the same millisecond
		// are still ordered deterministically.
		var cursorTime time.Time
		var cursorID string
		if err := h.db.QueryRow(ctx,
			`SELECT created_at, id FROM audit_logs WHERE id = $1`, cursor,
		).Scan(&cursorTime, &cursorID); err == nil {
			whereClauses = append(whereClauses, fmt.Sprintf(
				"(created_at, id) < ($%d, $%d)", idx, idx+1))
			args = append(args, cursorTime, cursorID)
			idx += 2
		}
	}

	where := ""
	if len(whereClauses) > 0 {
		where = "WHERE " + strings.Join(whereClauses, " AND ")
	}

	args = append(args, limit+1)
	query := fmt.Sprintf(`
		SELECT id, event_type, entity_type, entity_id, actor, metadata, created_at
		FROM audit_logs
		%s
		ORDER BY created_at DESC, id DESC
		LIMIT $%d`, where, idx)

	rows, err := h.db.Query(ctx, query, args...)
	if err != nil {
		h.log.Error().Err(err).Msg("list audit logs")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	defer rows.Close()

	items := make([]domain.AuditLog, 0, limit)
	for rows.Next() {
		var a domain.AuditLog
		if err := rows.Scan(
			&a.ID, &a.EventType, &a.EntityType, &a.EntityID,
			&a.Actor, &a.Metadata, &a.CreatedAt,
		); err != nil {
			h.log.Error().Err(err).Msg("scan audit log row")
			continue
		}
		items = append(items, a)
	}
	if rows.Err() != nil {
		h.log.Error().Err(rows.Err()).Msg("iterate audit log rows")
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
