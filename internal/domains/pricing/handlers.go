// Package pricing handles billing calculation and price preview endpoints.
package pricing

import (
	"encoding/json"
	"errors"
	"github.com/abaxus/abaxus-api/internal/projectctx"
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/observability"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
	"github.com/shopspring/decimal"
)

// Handler serves /v1/pricing endpoints.
type Handler struct {
	db      *pgxpool.Pool
	log     zerolog.Logger
	metrics *observability.Metrics
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{db: app.DB, log: app.Log, metrics: app.Metrics}
}

// Calculate handles POST /v1/pricing/calculate.
func (h *Handler) Calculate(c *fiber.Ctx) error {
	start := time.Now()
	defer func() {
		h.metrics.CalcDuration.Observe(time.Since(start).Seconds())
	}()

	var req domain.CalculateRequest
	if !apperr.ReadJSON(c, &req) {
		return nil
	}
	if req.SubscriptionID == "" || req.PeriodStart == "" || req.PeriodEnd == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"subscription_id, period_start, period_end are required", "")
	}
	if req.IdempotencyKey == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"idempotency_key is required", "idempotency_key")
	}

	result, err := Compute(c.UserContext(), h.db, req)
	if err != nil {
		switch err.Error() {
		case "subscription not found":
			return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Subscription not found", "subscription_id")
		case "plan version not found":
			return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Plan version not found", "")
		case "period_start must be ISO8601":
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", err.Error(), "period_start")
		case "period_end must be ISO8601":
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", err.Error(), "period_end")
		default:
			return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", err.Error(), "")
		}
	}

	return apperr.WriteJSON(c, fiber.StatusOK, result)
}

// Preview handles POST /v1/pricing/preview — no subscription needed, pass usage manually.
func (h *Handler) Preview(c *fiber.Ctx) error {
	var req domain.PreviewRequest
	if !apperr.ReadJSON(c, &req) {
		return nil
	}
	if req.PlanID == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "plan_id is required", "plan_id")
	}

	query := `SELECT definition, currency FROM price_plans WHERE id = $1 AND ($2 = '' OR project_id = $2)`
	args := []any{req.PlanID, projectctx.From(c.UserContext())}
	if req.PlanVersion != "" {
		query += ` AND version = $3`
		args = append(args, req.PlanVersion)
	} else {
		query += ` ORDER BY created_at DESC LIMIT 1`
	}

	var planDef json.RawMessage
	var currency string
	err := h.db.QueryRow(c.UserContext(), query, args...).Scan(&planDef, &currency)
	if errors.Is(err, pgx.ErrNoRows) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Plan not found", "plan_id")
	}
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Failed to load plan", "")
	}

	var plan domain.PricePlan
	_ = json.Unmarshal(planDef, &plan)

	usageMap := make(map[string]decimal.Decimal)
	for _, u := range req.Usage {
		usageMap[u.MetricKey] = u.Value
	}

	var lineItems []domain.LineItem
	totalAmount := decimal.Zero

	for _, charge := range plan.Charges {
		usageVal := usageMap[charge.MetricKey]
		li, err := calculateCharge(charge, usageVal)
		if err != nil {
			return apperr.WriteError(c, fiber.StatusInternalServerError, "CALCULATION_ERROR",
				err.Error(), charge.Key)
		}
		lineItems = append(lineItems, li)
		totalAmount = totalAmount.Add(li.Amount)
	}

	return apperr.WriteJSON(c, fiber.StatusOK, map[string]any{
		"plan_id":      req.PlanID,
		"currency":     currency,
		"total_amount": totalAmount,
		"line_items":   lineItems,
	})
}

// SpendForecast handles GET /v1/forecast/spend?subscription_id= .
func (h *Handler) SpendForecast(c *fiber.Ctx) error {
	id := c.Query("subscription_id")
	if id == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "subscription_id is required", "subscription_id")
	}
	f, err := ForecastSpend(c.UserContext(), h.db, id, time.Now().UTC())
	if errors.Is(err, ErrSubscriptionNotFound) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Subscription not found", "subscription_id")
	}
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", err.Error(), "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, f)
}
