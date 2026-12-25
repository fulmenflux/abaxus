// Package events handles event ingestion, backfill, and listing.
package events

import (
	"fmt"
	"strconv"
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/abaxus/abaxus-api/internal/observability"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// Handler serves event ingestion endpoints.
type Handler struct {
	svc          EventService
	log          zerolog.Logger
	metrics      *observability.Metrics
	maxBatchSize int
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{
		svc:          NewService(app),
		log:          app.Log,
		metrics:      app.Metrics,
		maxBatchSize: app.Cfg.Events.MaxBatchSize,
	}
}

// Ingest handles POST /v1/events.
func (h *Handler) Ingest(c *fiber.Ctx) error {
	var input domain.EventInput
	if !apperr.ReadJSONFast(c, &input) {
		return nil
	}
	detachInput(&input)
	eventID, ingestStatus, err := h.svc.Ingest(c.UserContext(), input)
	if err != nil {
		if apiErr, ok := err.(*domain.APIError); ok {
			return c.Status(errorStatus(apiErr.Code)).JSON(domain.APIErrorResponse{Error: *apiErr})
		}
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", err.Error(), "")
	}
	result := ingestResponse{EventID: eventID}
	switch ingestStatus {
	case StatusIdempotent:
		result.Idempotent = true
	case StatusQuarantined:
		result.Status = "quarantined"
	default:
		result.Status = "accepted"
	}
	return apperr.WriteJSON(c, fiber.StatusAccepted, result)
}

// ingestResponse is the body of a single-event answer. The fields are in the
// order a map would have been encoded (sorted keys) and the empty ones are
// omitted, so the bytes are the same as the map this replaced.
type ingestResponse struct {
	EventID    string `json:"event_id"`
	Idempotent bool   `json:"idempotent,omitempty"`
	Status     string `json:"status,omitempty"`
}

// IngestBatch handles POST /v1/events/batch.
func (h *Handler) IngestBatch(c *fiber.Ctx) error {
	var batch domain.BatchEventInput
	if !apperr.ReadJSONFast(c, &batch) {
		return nil
	}
	if len(batch.Events) == 0 {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"events array is empty", "events")
	}
	if len(batch.Events) > h.maxBatchSize {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			fmt.Sprintf("Batch exceeds max size of %d events", h.maxBatchSize), "events")
	}
	detachInputs(batch.Events)
	results, _ := h.svc.IngestBatch(c.UserContext(), batch.Events)
	return apperr.WriteJSON(c, fiber.StatusMultiStatus, domain.BatchResponse{Results: results})
}

// Backfill handles POST /v1/events/backfill — inserts directly, bypassing the queue.
func (h *Handler) Backfill(c *fiber.Ctx) error {
	var batch domain.BatchEventInput
	if !apperr.ReadJSONFast(c, &batch) {
		return nil
	}
	if len(batch.Events) == 0 {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"events array is empty", "events")
	}
	detachInputs(batch.Events)
	results, _ := h.svc.Backfill(c.UserContext(), batch.Events)
	return apperr.WriteJSON(c, fiber.StatusMultiStatus, domain.BatchResponse{Results: results})
}

// Histogram handles GET /v1/events/histogram.
func (h *Handler) Histogram(c *fiber.Ctx) error {
	fromStr := c.Query("from")
	toStr := c.Query("to")
	granularity := c.Query("granularity", "day")

	if fromStr == "" || toStr == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"from and to are required", "")
	}
	switch granularity {
	case "day", "week", "month":
	default:
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"granularity must be day, week, or month", "granularity")
	}
	from, err := time.Parse(time.RFC3339, fromStr)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "from must be ISO8601", "from")
	}
	to, err := time.Parse(time.RFC3339, toStr)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "to must be ISO8601", "to")
	}

	resp, err := h.svc.Histogram(c.UserContext(), from, to, granularity,
		c.Query("customer_id"), c.Query("metric_key"), c.Query("outcome_type"))
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, resp)
}

// List handles GET /v1/events.
func (h *Handler) List(c *fiber.Ctx) error {
	limit := 50
	if ls := c.Query("limit"); ls != "" {
		if n, err := strconv.Atoi(ls); err == nil && n > 0 && n <= 200 {
			limit = n
		}
	}

	f := ListFilter{
		CustomerID:     c.Query("customer_id"),
		SubscriptionID: c.Query("subscription_id"),
		MetricKey:      c.Query("metric_key"),
		OutcomeType:    c.Query("outcome_type"),
		ProjectID:      middleware.ProjectIDFromContext(c.UserContext()),
		Cursor:         c.Query("cursor"),
		Limit:          limit,
	}
	if ts := c.Query("timestamp_from"); ts != "" {
		if t, err := time.Parse(time.RFC3339, ts); err == nil {
			f.TimestampFrom = &t
		}
	}
	if ts := c.Query("timestamp_to"); ts != "" {
		if t, err := time.Parse(time.RFC3339, ts); err == nil {
			f.TimestampTo = &t
		}
	}

	page, err := h.svc.List(c.UserContext(), f)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, page)
}
