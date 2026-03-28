// Package metrics handles billable metric definition CRUD.
package metrics

import (
	"fmt"
	"time"

	"github.com/abaxus/abaxus-api/internal/aggregation"
	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// Handler serves /v1/metrics endpoints.
type Handler struct {
	db    *pgxpool.Pool
	log   zerolog.Logger
	audit *audit.Writer
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{db: app.DB, log: app.Log, audit: app.Audit}
}

// Create handles POST /v1/metrics.
func (h *Handler) Create(c *fiber.Ctx) error {
	var m domain.Metric
	if !apperr.ReadJSON(c, &m) {
		return nil
	}
	if m.Key == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"key is required", "key")
	}
	if !aggregation.Type(m.AggregationType).IsValid() {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			fmt.Sprintf("aggregation_type must be one of: sum, count, max, min, last, unique_count, percentile"),
			"aggregation_type")
	}
	if m.ValueType == "" {
		m.ValueType = "decimal"
	}
	m.Active = true

	_, err := h.db.Exec(c.UserContext(),
		`INSERT INTO metrics (key, display_name, aggregation_type, value_type, filterable_props)
		 VALUES ($1,$2,$3,$4,$5)`,
		m.Key, m.DisplayName, m.AggregationType, m.ValueType, m.FilterableProps,
	)
	if err != nil {
		if isUniqueViolation(err) {
			return apperr.WriteError(c, fiber.StatusConflict, "CONFLICT",
				"Metric with this key already exists", "key")
		}
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to create metric", "")
	}
	h.audit.Log("metric.created", "metric", m.Key, map[string]any{
		"aggregation_type": m.AggregationType,
	})
	return apperr.WriteJSON(c, fiber.StatusCreated, m)
}

// List handles GET /v1/metrics.
func (h *Handler) List(c *fiber.Ctx) error {
	query := `SELECT key, display_name, aggregation_type, value_type,
	           filterable_props, active, created_at FROM metrics`
	var args []any
	if c.Query("active") == "true" {
		query += ` WHERE active = true`
	}
	query += ` ORDER BY key`

	rows, err := h.db.Query(c.UserContext(), query, args...)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Query failed", "")
	}
	defer rows.Close()

	var items []domain.Metric
	for rows.Next() {
		var m domain.Metric
		var createdAt time.Time
		if err := rows.Scan(&m.Key, &m.DisplayName, &m.AggregationType, &m.ValueType,
			&m.FilterableProps, &m.Active, &createdAt); err != nil {
			continue
		}
		m.CreatedAt = createdAt.Format(time.RFC3339)
		items = append(items, m)
	}
	if items == nil {
		items = []domain.Metric{}
	}
	return apperr.WriteJSON(c, fiber.StatusOK,
		domain.CursorPage[domain.Metric]{Data: items, HasMore: false})
}

// Update handles PATCH /v1/metrics/:key.
func (h *Handler) Update(c *fiber.Ctx) error {
	key := c.Params("key")
	var patch struct {
		DisplayName     *string  `json:"display_name"`
		FilterableProps []string `json:"filterable_properties"`
	}
	if !apperr.ReadJSON(c, &patch) {
		return nil
	}
	if patch.DisplayName != nil {
		if _, err := h.db.Exec(c.UserContext(),
			`UPDATE metrics SET display_name = $1 WHERE key = $2`, *patch.DisplayName, key); err != nil {
			return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
				"Update failed", "")
		}
	}
	if patch.FilterableProps != nil {
		if _, err := h.db.Exec(c.UserContext(),
			`UPDATE metrics SET filterable_props = $1 WHERE key = $2`, patch.FilterableProps, key); err != nil {
			return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
				"Update failed", "")
		}
	}
	h.audit.Log("metric.updated", "metric", key, nil)
	return apperr.WriteJSON(c, fiber.StatusOK, map[string]string{"status": "updated"})
}

// Delete handles DELETE /v1/metrics/:key (soft-delete).
func (h *Handler) Delete(c *fiber.Ctx) error {
	key := c.Params("key")
	tag, err := h.db.Exec(c.UserContext(),
		`UPDATE metrics SET active = false WHERE key = $1 AND active = true`, key)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Delete failed", "")
	}
	if tag.RowsAffected() == 0 {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND",
			"Metric not found or already inactive", "key")
	}
	h.audit.Log("metric.deactivated", "metric", key, nil)
	return apperr.WriteJSON(c, fiber.StatusOK, map[string]string{"status": "deactivated"})
}

func isUniqueViolation(err error) bool {
	msg := err.Error()
	return contains(msg, "duplicate key") || contains(msg, "unique")
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || len(s) > 0 && containsStr(s, sub))
}

func containsStr(s, sub string) bool {
	for i := 0; i <= len(s)-len(sub); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
