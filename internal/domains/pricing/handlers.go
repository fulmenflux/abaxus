// Package pricing handles billing calculation and price preview endpoints.
package pricing

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/abaxus/abaxus-api/internal/aggregation"
	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/idgen"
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

	// Return existing calculation on idempotency match.
	var existingResult json.RawMessage
	err := h.db.QueryRow(c.UserContext(),
		`SELECT result FROM calculations WHERE idempotency_key = $1`, req.IdempotencyKey,
	).Scan(&existingResult)
	if err == nil {
		c.Set(fiber.HeaderContentType, fiber.MIMEApplicationJSONCharsetUTF8)
		return c.Status(fiber.StatusOK).Send(existingResult)
	}

	periodStart, err := time.Parse(time.RFC3339, req.PeriodStart)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"period_start must be ISO8601", "period_start")
	}
	periodEnd, err := time.Parse(time.RFC3339, req.PeriodEnd)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"period_end must be ISO8601", "period_end")
	}

	// Load subscription.
	var sub domain.Subscription
	err = h.db.QueryRow(c.UserContext(),
		`SELECT id, customer_id, plan_id, plan_version, start_date, end_date, overrides, billing_anchor, status
		 FROM subscriptions WHERE id = $1`,
		req.SubscriptionID,
	).Scan(&sub.ID, &sub.CustomerID, &sub.PlanID, &sub.PlanVersion, &sub.StartDate, &sub.EndDate,
		&sub.Overrides, &sub.BillingAnchor, &sub.Status)
	if errors.Is(err, pgx.ErrNoRows) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Subscription not found", "subscription_id")
	}
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to load subscription", "")
	}
	if req.CustomerID == "" {
		req.CustomerID = sub.CustomerID
	}

	// Load plan definition.
	var planDef json.RawMessage
	var planCurrency string
	err = h.db.QueryRow(c.UserContext(),
		`SELECT definition, currency FROM price_plans WHERE id = $1 AND version = $2`,
		sub.PlanID, sub.PlanVersion,
	).Scan(&planDef, &planCurrency)
	if errors.Is(err, pgx.ErrNoRows) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Plan version not found", "")
	}
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Failed to load plan", "")
	}

	var plan domain.PricePlan
	if err := json.Unmarshal(planDef, &plan); err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Invalid plan definition", "")
	}

	// Apply subscription overrides.
	overrides := make(map[string]json.RawMessage)
	if len(sub.Overrides) > 0 {
		_ = json.Unmarshal(sub.Overrides, &overrides)
	}

	var lineItems []domain.LineItem
	totalAmount := decimal.Zero

	for _, charge := range plan.Charges {
		if override, ok := overrides[charge.Key]; ok {
			charge.Properties = override
		}

		var usageVal decimal.Decimal
		if charge.Model != "flat_fee" {
			var aggType string
			_ = h.db.QueryRow(c.UserContext(),
				`SELECT aggregation_type FROM metrics WHERE key = $1`, charge.MetricKey,
			).Scan(&aggType)
			if aggType == "" {
				aggType = string(aggregation.Sum)
			}

			r, err := aggregation.ParseSQL(aggType, h.db).Aggregate(c.UserContext(), aggregation.AggregateParams{
				CustomerID:     sub.CustomerID,
				SubscriptionID: sub.ID,
				MetricKey:      charge.MetricKey,
				PeriodStart:    periodStart,
				PeriodEnd:      periodEnd,
			})
			if err == nil {
				usageVal = r.Value
			}
		}

		li, err := calculateCharge(charge, usageVal)
		if err != nil {
			return apperr.WriteError(c, fiber.StatusInternalServerError, "CALCULATION_ERROR",
				err.Error(), charge.Key)
		}
		lineItems = append(lineItems, li)
		totalAmount = totalAmount.Add(li.Amount)
	}

	calcID := idgen.NewULID()
	now := time.Now().UTC()

	result := domain.CalculationResult{
		CalculationID:  calcID,
		CustomerID:     sub.CustomerID,
		SubscriptionID: sub.ID,
		PeriodStart:    periodStart,
		PeriodEnd:      periodEnd,
		Currency:       planCurrency,
		TotalAmount:    totalAmount,
		LineItems:      lineItems,
		ComputedAt:     now,
	}

	checksumData, _ := json.Marshal(result)
	result.Checksum = idgen.SHA256Hex(checksumData)

	resultJSON, _ := json.Marshal(result)
	_, _ = h.db.Exec(c.UserContext(),
		`INSERT INTO calculations (id, customer_id, subscription_id, period_start, period_end, result, checksum, computed_at, idempotency_key)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		 ON CONFLICT (idempotency_key) DO NOTHING`,
		calcID, sub.CustomerID, sub.ID, periodStart, periodEnd, resultJSON, result.Checksum, now, req.IdempotencyKey,
	)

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

	query := `SELECT definition, currency FROM price_plans WHERE id = $1`
	args := []any{req.PlanID}
	if req.PlanVersion != "" {
		query += ` AND version = $2`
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
