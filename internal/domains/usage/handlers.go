package usage

import (
	"errors"
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/httputil"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/abaxus/abaxus-api/internal/webhooks"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// Handler serves /v1/usage endpoints. All business logic lives in the
// package-level Summary/Compute/Verify/Export functions (service.go) so it
// can be reused by the Usage Ledger Interface's Core implementation
// (internal/ledger, ADR-007) — this type only handles HTTP transport
// concerns (parsing, validation, status codes).
type Handler struct {
	repo UsageRepository
	// db is retained specifically for aggregation.ParseSQL which requires an Executor.
	db       *pgxpool.Pool
	log      zerolog.Logger
	webhooks *webhooks.Writer
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{repo: NewPostgresRepository(app.DB), db: app.DB, log: app.Log, webhooks: app.Webhooks}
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

	aggValue, updatedAt, err := Summary(c.UserContext(), h.repo, customerID, metricKey, periodStart)
	if err != nil {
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

	result, err := Compute(c.UserContext(), h.repo, h.db, req.CustomerID, req.SubscriptionID, req.MetricKey, periodStart, periodEnd)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Metric not found", "metric_key")
		}
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Computation failed", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, result)
}

// Verify handles POST /v1/usage/verify (ADR-009) — see Verify (service.go)
// for the recompute-and-diff logic.
func (h *Handler) Verify(c *fiber.Ctx) error {
	var req domain.UsageVerifyRequest
	if !apperr.ReadJSON(c, &req) {
		return nil
	}
	if req.PeriodStart == "" || req.PeriodEnd == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"period_start and period_end are required", "")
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

	result, err := Verify(c.UserContext(), h.repo, h.db, req.CustomerID, req.MetricKey, periodStart, periodEnd)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to list usage aggregates", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, result)
}

// Export handles POST /v1/usage/export — see Export (service.go) for the
// sink-dispatch logic (ADR-007's concrete surface, Phase 5).
func (h *Handler) Export(c *fiber.Ctx) error {
	var req domain.UsageExportRequest
	if !apperr.ReadJSON(c, &req) {
		return nil
	}
	if req.PeriodStart == "" || req.PeriodEnd == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"period_start and period_end are required", "")
	}
	if req.Sink != "postgres" && req.Sink != "webhook" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			`sink must be "postgres" or "webhook"`, "sink")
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
	if req.Sink == "postgres" && (req.Destination.DSN == "" || req.Destination.Table == "") {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"destination.dsn and destination.table are required for the postgres sink", "destination")
	}

	projectID := middleware.ProjectIDFromContext(c.UserContext())
	if projectID == "" {
		projectID = "proj_default"
	}
	result, err := Export(c.UserContext(), h.repo, h.webhooks, projectID, req.CustomerID, req.MetricKey, req.Sink, periodStart, periodEnd, req.Destination)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", err.Error(), "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, result)
}
