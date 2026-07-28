// Package metrics handles billable metric definition CRUD.
package metrics

import (
	"github.com/abaxus/abaxus-api/internal/aggregation"
	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// Handler serves /v1/metrics endpoints.
type Handler struct {
	repo  MetricRepository
	log   zerolog.Logger
	audit *audit.Writer
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{repo: NewPostgresRepository(app.DB), log: app.Log, audit: app.Audit}
}

// Create handles POST /v1/metrics.
func (h *Handler) Create(c *fiber.Ctx) error {
	var m domain.Metric
	if !apperr.ReadJSON(c, &m) {
		return nil
	}
	if m.Key == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "key is required", "key")
	}
	if !aggregation.Type(m.AggregationType).IsValid() {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"aggregation_type must be one of: sum, count, max, min, last, unique_count, percentile",
			"aggregation_type")
	}
	if m.ValueType == "" {
		m.ValueType = "decimal"
	}
	if m.LateEventPolicy == "" {
		m.LateEventPolicy = config.DefaultLateEventPolicy
	} else if !config.IsValidLateEventPolicy(m.LateEventPolicy) {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"late_event_policy must be one of: accept_into_open_period, route_to_next_period, reject, quarantine",
			"late_event_policy")
	}
	if m.ClockSkewToleranceSeconds == 0 {
		m.ClockSkewToleranceSeconds = config.DefaultClockSkewToleranceSeconds
	} else if m.ClockSkewToleranceSeconds < 0 {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"clock_skew_tolerance_seconds must be >= 0", "clock_skew_tolerance_seconds")
	}
	if m.Kind == "" {
		m.Kind = config.DefaultMetricKind
	} else if !config.IsValidMetricKind(m.Kind) {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"kind must be one of: counter, outcome", "kind")
	}
	if m.Kind == config.MetricKindOutcome &&
		m.AggregationType != string(aggregation.Count) && m.AggregationType != string(aggregation.UniqueCount) {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"outcome metrics must use aggregation_type count or unique_count", "aggregation_type")
	}
	m.Active = true

	if err := h.repo.Insert(c.UserContext(), m); err != nil {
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
	items, err := h.repo.List(c.UserContext(), c.Query("active") == "true")
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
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
		DisplayName               *string  `json:"display_name"`
		FilterableProps           []string `json:"filterable_properties"`
		ClockSkewToleranceSeconds *int     `json:"clock_skew_tolerance_seconds"`
		LateEventPolicy           *string  `json:"late_event_policy"`
	}
	if !apperr.ReadJSON(c, &patch) {
		return nil
	}
	if patch.DisplayName != nil {
		if err := h.repo.UpdateDisplayName(c.UserContext(), key, *patch.DisplayName); err != nil {
			return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Update failed", "")
		}
	}
	if patch.FilterableProps != nil {
		if err := h.repo.UpdateFilterableProps(c.UserContext(), key, patch.FilterableProps); err != nil {
			return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Update failed", "")
		}
	}
	if patch.LateEventPolicy != nil && !config.IsValidLateEventPolicy(*patch.LateEventPolicy) {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"late_event_policy must be one of: accept_into_open_period, route_to_next_period, reject, quarantine",
			"late_event_policy")
	}
	if patch.ClockSkewToleranceSeconds != nil && *patch.ClockSkewToleranceSeconds < 0 {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"clock_skew_tolerance_seconds must be >= 0", "clock_skew_tolerance_seconds")
	}
	if patch.ClockSkewToleranceSeconds != nil || patch.LateEventPolicy != nil {
		if err := h.repo.UpdatePolicy(c.UserContext(), key, patch.ClockSkewToleranceSeconds, patch.LateEventPolicy); err != nil {
			return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Update failed", "")
		}
	}
	h.audit.Log("metric.updated", "metric", key, nil)
	return apperr.WriteJSON(c, fiber.StatusOK, map[string]string{"status": "updated"})
}

// Delete handles DELETE /v1/metrics/:key (soft-delete).
func (h *Handler) Delete(c *fiber.Ctx) error {
	key := c.Params("key")
	found, err := h.repo.Deactivate(c.UserContext(), key)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Delete failed", "")
	}
	if !found {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND",
			"Metric not found or already inactive", "key")
	}
	h.audit.Log("metric.deactivated", "metric", key, nil)
	return apperr.WriteJSON(c, fiber.StatusOK, map[string]string{"status": "deactivated"})
}
