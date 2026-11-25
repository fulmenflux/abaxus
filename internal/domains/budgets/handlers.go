package budgets

import (
	"errors"
	"strings"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
	"github.com/shopspring/decimal"
)

// Handler serves /v1/budgets.
type Handler struct {
	svc   *Service
	log   zerolog.Logger
	audit *audit.Writer
}

// New creates a Handler and its Service from the application container.
func New(app *container.App) (*Handler, *Service) {
	svc := NewService(app.DB, app.Webhooks, app.Log)
	return &Handler{svc: svc, log: app.Log, audit: app.Audit}, svc
}

type upsertBody struct {
	CustomerID string `json:"customer_id"`
	MetricKey  string `json:"metric_key"`
	Limit      string `json:"limit"`
	Thresholds []int  `json:"thresholds"`
	HardCap    bool   `json:"hard_cap"`
}

// Upsert handles POST /v1/budgets.
func (h *Handler) Upsert(c *fiber.Ctx) error {
	var b upsertBody
	if !apperr.ReadJSON(c, &b) {
		return nil
	}
	if b.CustomerID == "" || b.MetricKey == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "customer_id and metric_key are required", "customer_id")
	}
	limit, err := decimal.NewFromString(strings.TrimSpace(b.Limit))
	if err != nil || !limit.IsPositive() {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "limit must be a number greater than zero", "limit")
	}
	budget, err := h.svc.Upsert(c.UserContext(), Input{CustomerID: b.CustomerID, MetricKey: b.MetricKey, Limit: limit, Thresholds: b.Thresholds, HardCap: b.HardCap})
	if err != nil {
		if strings.Contains(err.Error(), "thresholds") {
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", err.Error(), "thresholds")
		}
		h.log.Error().Err(err).Msg("upsert budget")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Failed to save budget", "")
	}
	h.audit.LogCtx(c.UserContext(), "budget.saved", "budget", budget.ID, map[string]any{
		"customer_id": b.CustomerID, "metric_key": b.MetricKey, "limit": limit.String(), "hard_cap": b.HardCap,
	})
	return apperr.WriteJSON(c, fiber.StatusOK, budget)
}

// List handles GET /v1/budgets?customer_id=.
func (h *Handler) List(c *fiber.Ctx) error {
	items, err := h.svc.List(c.UserContext(), c.Query("customer_id"))
	if err != nil {
		h.log.Error().Err(err).Msg("list budgets")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, fiber.Map{"data": items})
}

// Delete handles DELETE /v1/budgets/:id.
func (h *Handler) Delete(c *fiber.Ctx) error {
	err := h.svc.Delete(c.UserContext(), c.Params("id"))
	if errors.Is(err, ErrNotFound) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Budget not found", "id")
	}
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Failed to delete budget", "")
	}
	h.audit.LogCtx(c.UserContext(), "budget.deleted", "budget", c.Params("id"), nil)
	return c.SendStatus(fiber.StatusNoContent)
}

// Forecast handles GET /v1/budgets/forecast?customer_id=&metric_key=.
func (h *Handler) Forecast(c *fiber.Ctx) error {
	cust, metric := c.Query("customer_id"), c.Query("metric_key")
	if cust == "" || metric == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "customer_id and metric_key are required", "")
	}
	f, err := h.svc.Forecast(c.UserContext(), cust, metric)
	switch {
	case errors.Is(err, ErrNotForecastable):
		return apperr.WriteError(c, fiber.StatusUnprocessableEntity, "NOT_FORECASTABLE", err.Error(), "metric_key")
	case err != nil && strings.Contains(err.Error(), "does not exist"):
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", err.Error(), "metric_key")
	case err != nil:
		h.log.Error().Err(err).Msg("forecast")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, f)
}
