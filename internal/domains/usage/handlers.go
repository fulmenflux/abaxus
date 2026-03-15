package usage

import (
	"errors"
	"fmt"
	"time"

	"github.com/abaxus/abaxus-api/internal/aggregation"
	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/httputil"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
	"github.com/shopspring/decimal"
)

// Handler serves /v1/usage endpoints.
type Handler struct {
	db  *pgxpool.Pool
	log zerolog.Logger
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{db: app.DB, log: app.Log}
}

// Summary handles GET /v1/usage/summary — serves from materialised aggregates.
func (h *Handler) Summary(c *fiber.Ctx) error {
	customerID := c.Query("customer_id")
	metricKey := c.Query("metric_key")
	if customerID == "" || metricKey == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"customer_id and metric_key are required", "")
	}

	periodStart, periodEnd, err := httputil.ParsePeriod(c.Query("period_start"), c.Query("period_end"))
	if err != nil {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", err.Error(), "")
	}

	var aggValue decimal.Decimal
	var eventCount int64
	var updatedAt time.Time

	err = h.db.QueryRow(c.UserContext(),
		`SELECT agg_value, event_count, updated_at FROM usage_aggregates
		 WHERE customer_id = $1 AND metric_key = $2 AND period_start = $3`,
		customerID, metricKey, periodStart,
	).Scan(&aggValue, &eventCount, &updatedAt)

	if errors.Is(err, pgx.ErrNoRows) {
		aggValue = decimal.Zero
		eventCount = 0
		updatedAt = time.Now().UTC()
	} else if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Aggregation query failed", "")
	}

	lagSeconds := time.Since(updatedAt).Milliseconds() / 1000
	return apperr.WriteJSON(c, fiber.StatusOK, domain.UsageSummary{
		CustomerID:  customerID,
		MetricKey:   metricKey,
		PeriodStart: periodStart,
		PeriodEnd:   periodEnd,
		Value:       aggValue,
		Meta:        domain.UsageMeta{Consistency: config.ConsistencyEventual, LagSeconds: lagSeconds},
	})
}

// Compute handles POST /v1/usage/compute — exact aggregation from raw events.
func (h *Handler) Compute(c *fiber.Ctx) error {
	var req domain.UsageComputeRequest
	if !apperr.ReadJSON(c, &req) {
		return nil
	}
	if req.CustomerID == "" || req.MetricKey == "" || req.PeriodStart == "" || req.PeriodEnd == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"customer_id, metric_key, period_start, period_end are required", "")
	}
	if req.IdempotencyKey == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"idempotency_key is required", "idempotency_key")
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

	var aggType string
	err = h.db.QueryRow(c.UserContext(),
		`SELECT aggregation_type FROM metrics WHERE key = $1`, req.MetricKey).Scan(&aggType)
	if errors.Is(err, pgx.ErrNoRows) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Metric not found", "metric_key")
	}
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to lookup metric", "")
	}

	agg := aggregation.ParseSQL(aggType, h.db)
	aggResult, err := agg.Aggregate(c.UserContext(), aggregation.AggregateParams{
		CustomerID:     req.CustomerID,
		SubscriptionID: req.SubscriptionID,
		MetricKey:      req.MetricKey,
		PeriodStart:    periodStart,
		PeriodEnd:      periodEnd,
	})
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Computation failed", "")
	}
	value := aggResult.Value
	eventCount := aggResult.EventCount

	var lateCount int64
	_ = h.db.QueryRow(c.UserContext(),
		`SELECT COUNT(*) FROM events
		 WHERE customer_id = $1 AND metric_key = $2
		 AND timestamp >= $3 AND timestamp < $4 AND received_at > $4`,
		req.CustomerID, req.MetricKey, periodStart, periodEnd,
	).Scan(&lateCount)

	checksumData := fmt.Sprintf("%s|%s|%s|%s|%s|%d",
		req.CustomerID, req.MetricKey,
		periodStart.Format(time.RFC3339), periodEnd.Format(time.RFC3339),
		value.String(), eventCount)

	result := domain.UsageComputeResult{
		CustomerID:     req.CustomerID,
		SubscriptionID: req.SubscriptionID,
		MetricKey:      req.MetricKey,
		PeriodStart:    periodStart,
		PeriodEnd:      periodEnd,
		Value:          value,
		EventCount:     eventCount,
		LateEventCount: lateCount,
		Checksum:       idgen.SHA256Hex([]byte(checksumData)),
		ComputedAt:     time.Now().UTC(),
		Meta:           domain.UsageMeta{Consistency: config.ConsistencyExact},
	}
	return apperr.WriteJSON(c, fiber.StatusOK, result)
}
