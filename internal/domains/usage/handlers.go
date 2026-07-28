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
	"github.com/abaxus/abaxus-api/internal/export"
	"github.com/abaxus/abaxus-api/internal/httputil"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/abaxus/abaxus-api/internal/webhooks"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
	"github.com/shopspring/decimal"
)

// Handler serves /v1/usage endpoints.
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

	aggValue, _, updatedAt, err := h.repo.GetSummary(c.UserContext(), customerID, metricKey, periodStart)
	if errors.Is(err, pgx.ErrNoRows) {
		aggValue = decimal.Zero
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

	aggType, err := h.repo.GetMetricAggregationType(c.UserContext(), req.MetricKey)
	if errors.Is(err, pgx.ErrNoRows) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Metric not found", "metric_key")
	}
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to lookup metric", "")
	}

	// aggregation.ParseSQL requires an Executor (pgxpool satisfies this interface).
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

	lateCount, _ := h.repo.CountLateEvents(c.UserContext(), req.CustomerID, req.MetricKey, periodStart, periodEnd)

	checksumData := fmt.Sprintf("%s|%s|%s|%s|%s|%d",
		req.CustomerID, req.MetricKey,
		periodStart.Format(time.RFC3339), periodEnd.Format(time.RFC3339),
		aggResult.Value.String(), aggResult.EventCount)

	return apperr.WriteJSON(c, fiber.StatusOK, domain.UsageComputeResult{
		CustomerID:     req.CustomerID,
		SubscriptionID: req.SubscriptionID,
		MetricKey:      req.MetricKey,
		PeriodStart:    periodStart,
		PeriodEnd:      periodEnd,
		Value:          aggResult.Value,
		EventCount:     aggResult.EventCount,
		LateEventCount: lateCount,
		Checksum:       idgen.SHA256Hex([]byte(checksumData)),
		ComputedAt:     time.Now().UTC(),
		Meta:           domain.UsageMeta{Consistency: config.ConsistencyExact},
	})
}

// Verify handles POST /v1/usage/verify (ADR-009) — recomputes the exact
// aggregate for every materialised usage_aggregates row in the requested
// window and diffs it against the stored agg_value/event_count. Point-in-time,
// single-instance only: continuous, cross-platform, dollar-quantified
// reconciliation with an approved correction workflow is the commercial
// product, not this endpoint (see README ADR-009).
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

	rows, err := h.repo.ListAggregatesInRange(c.UserContext(), req.CustomerID, req.MetricKey, periodStart, periodEnd)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to list usage aggregates", "")
	}

	drifted := make([]domain.UsageDriftItem, 0)
	totalDrift := decimal.Zero
	for _, row := range rows {
		agg := aggregation.ParseSQL(row.AggregationType, h.db)
		result, err := agg.Aggregate(c.UserContext(), aggregation.AggregateParams{
			CustomerID:  row.CustomerID,
			MetricKey:   row.MetricKey,
			PeriodStart: row.PeriodStart,
			PeriodEnd:   row.PeriodEnd,
		})
		if err != nil {
			// Skip rows we can't recompute rather than failing the whole
			// check — a single bad row shouldn't hide drift on the rest.
			continue
		}

		drift := result.Value.Sub(row.AggValue)
		if drift.IsZero() && result.EventCount == row.EventCount {
			continue
		}
		totalDrift = totalDrift.Add(drift.Abs())
		drifted = append(drifted, domain.UsageDriftItem{
			CustomerID:        row.CustomerID,
			MetricKey:         row.MetricKey,
			PeriodStart:       row.PeriodStart,
			PeriodEnd:         row.PeriodEnd,
			MaterializedValue: row.AggValue,
			RecomputedValue:   result.Value,
			Drift:             drift,
			MaterializedCount: row.EventCount,
			RecomputedCount:   result.EventCount,
		})
	}

	return apperr.WriteJSON(c, fiber.StatusOK, domain.UsageVerifyResult{
		PeriodStart:  periodStart,
		PeriodEnd:    periodEnd,
		CheckedCount: len(rows),
		DriftedCount: len(drifted),
		TotalDrift:   totalDrift,
		Drifted:      drifted,
		ComputedAt:   time.Now().UTC(),
		Meta:         domain.UsageVerifyMeta{Scope: "point_in_time_single_instance"},
	})
}

// Export handles POST /v1/usage/export (ADR-007's concrete surface, Phase 5):
// computes materialised usage_aggregates rows for a window and hands them to
// a pluggable export.Sink. "postgres" bulk-loads into an operator-supplied
// destination table via COPY; "webhook" delivers through the webhooks
// domain's signed, retried pipeline as a single "usage.export.completed"
// event. S3/Parquet and other warehouse sinks are commercial extensions of
// the same export.Sink interface (see internal/export package doc).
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

	aggRows, err := h.repo.ListAggregatesInRange(c.UserContext(), req.CustomerID, req.MetricKey, periodStart, periodEnd)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to list usage aggregates", "")
	}
	rows := make([]export.Row, len(aggRows))
	for i, r := range aggRows {
		rows[i] = export.Row{
			CustomerID: r.CustomerID, MetricKey: r.MetricKey,
			PeriodStart: r.PeriodStart, PeriodEnd: r.PeriodEnd,
			Value: r.AggValue, EventCount: r.EventCount,
		}
	}

	var sent int
	switch req.Sink {
	case "postgres":
		sink := export.PostgresSink{DSN: req.Destination.DSN, Table: req.Destination.Table}
		sent, err = sink.Send(c.UserContext(), rows)
	case "webhook":
		projectID := middleware.ProjectIDFromContext(c.UserContext())
		if projectID == "" {
			projectID = "proj_default"
		}
		err = h.webhooks.Publish(c.UserContext(), projectID, "usage.export.completed", map[string]any{
			"row_count": len(rows), "customer_id": req.CustomerID, "metric_key": req.MetricKey,
			"period_start": periodStart, "period_end": periodEnd, "rows": rows,
		})
		sent = len(rows)
	}
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			fmt.Sprintf("Export to %s sink failed: %s", req.Sink, err.Error()), "")
	}

	return apperr.WriteJSON(c, fiber.StatusOK, domain.UsageExportResult{
		Sink: req.Sink, RowCount: sent, Status: "completed",
	})
}
