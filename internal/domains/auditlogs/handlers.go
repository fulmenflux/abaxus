// Package auditlogs exposes the centralized audit log over HTTP.
package auditlogs

import (
	"strconv"
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/audit"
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

// Export handles GET /v1/audit-logs/export — same filters as List, but
// returns every matching entry (oldest first, capped at ExportMaxRows)
// instead of a paginated page. Warehouse-scale export sinks are Phase 5
// (§13); this is the bounded, on-demand OSS export (§11).
func (h *Handler) Export(c *fiber.Ctx) error {
	ctx := c.UserContext()

	f := AuditLogFilter{
		EventType:  c.Query("event_type"),
		EntityType: c.Query("entity_type"),
		EntityID:   c.Query("entity_id"),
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

	items, err := h.repo.Export(ctx, f)
	if err != nil {
		h.log.Error().Err(err).Msg("export audit logs")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	if items == nil {
		items = []domain.AuditLog{}
	}
	return apperr.WriteJSON(c, fiber.StatusOK, map[string]any{
		"data":      items,
		"count":     len(items),
		"truncated": len(items) == ExportMaxRows,
	})
}

// Trail handles GET /v1/audit-logs/entities/:entity_type/:entity_id — the
// full chronological history for one entity (§11).
func (h *Handler) Trail(c *fiber.Ctx) error {
	items, err := h.repo.Trail(c.UserContext(), c.Params("entity_type"), c.Params("entity_id"))
	if err != nil {
		h.log.Error().Err(err).Msg("audit trail")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	if items == nil {
		items = []domain.AuditLog{}
	}
	return apperr.WriteJSON(c, fiber.StatusOK, domain.CursorPage[domain.AuditLog]{Data: items, HasMore: false})
}

// Verify handles GET /v1/audit-logs/verify — recomputes the hash chain from
// GenesisHash and reports the first break, if any (ADR-004). Tamper-*evidence*
// only: external anchoring and RBAC-scoped compliance exports are commercial.
func (h *Handler) Verify(c *fiber.Ctx) error {
	items, err := h.repo.ListForVerify(c.UserContext())
	if err != nil {
		h.log.Error().Err(err).Msg("verify audit chain")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	result := domain.AuditVerifyResult{Valid: true, ComputedAt: time.Now().UTC()}
	expectedPrev := audit.GenesisHash
	for _, a := range items {
		result.CheckedCount++
		expectedHash := audit.ComputeChainHash(expectedPrev, audit.ChainInput{
			ID: a.ID, EventType: a.EventType, EntityType: a.EntityType, EntityID: a.EntityID,
			Actor: a.Actor, MetadataJSON: a.Metadata, CreatedAt: a.CreatedAt,
		})
		if a.PrevHash != expectedPrev || a.Hash != expectedHash {
			result.Valid = false
			seq := a.Seq
			result.BrokenAtSeq = &seq
			result.BrokenAtID = a.ID
			break
		}
		expectedPrev = a.Hash
	}
	return apperr.WriteJSON(c, fiber.StatusOK, result)
}
