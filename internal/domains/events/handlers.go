// Package events handles event ingestion, backfill, and listing.
package events

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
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
)

// Handler serves event ingestion endpoints.
type Handler struct {
	db           *pgxpool.Pool
	log          zerolog.Logger
	metrics      *observability.Metrics
	maxBatchSize int
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{
		db:           app.DB,
		log:          app.Log,
		metrics:      app.Metrics,
		maxBatchSize: app.Cfg.MaxBatchSize,
	}
}

// Ingest handles POST /v1/events.
func (h *Handler) Ingest(c *fiber.Ctx) error {
	var input domain.EventInput
	if !apperr.ReadJSON(c, &input) {
		return nil
	}
	result, status, apiErr := h.ingestOne(c.UserContext(), input)
	if apiErr != nil {
		return c.Status(status).JSON(domain.APIErrorResponse{Error: *apiErr})
	}
	return apperr.WriteJSON(c, status, result)
}

// IngestBatch handles POST /v1/events/batch.
func (h *Handler) IngestBatch(c *fiber.Ctx) error {
	var batch domain.BatchEventInput
	if !apperr.ReadJSON(c, &batch) {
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

	results := make([]domain.BatchItemResult, len(batch.Events))
	for i, ev := range batch.Events {
		result, status, apiErr := h.ingestOne(c.UserContext(), ev)
		if apiErr != nil {
			results[i] = domain.BatchItemResult{Index: i, Status: status, Error: apiErr}
		} else {
			results[i] = domain.BatchItemResult{
				Index:      i,
				Status:     status,
				EventID:    result["event_id"].(string),
				Idempotent: result["idempotent"] == true,
			}
		}
	}
	return apperr.WriteJSON(c, fiber.StatusMultiStatus, domain.BatchResponse{Results: results})
}

// Backfill handles POST /v1/events/backfill — inserts directly, bypassing the queue.
func (h *Handler) Backfill(c *fiber.Ctx) error {
	var batch domain.BatchEventInput
	if !apperr.ReadJSON(c, &batch) {
		return nil
	}
	if len(batch.Events) == 0 {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"events array is empty", "events")
	}

	results := make([]domain.BatchItemResult, len(batch.Events))
	periodsToRecompute := make(map[string]bool)

	for i, ev := range batch.Events {
		evt, apiErr := validateInput(ev)
		if apiErr != nil {
			results[i] = domain.BatchItemResult{Index: i, Status: fiber.StatusBadRequest, Error: apiErr}
			continue
		}

		isDup, existingID, err := h.checkIdempotency(c.UserContext(), evt.IdempotencyKey)
		if err != nil {
			results[i] = domain.BatchItemResult{Index: i, Status: fiber.StatusInternalServerError,
				Error: &domain.APIError{Code: "INTERNAL_ERROR", Message: "Idempotency check failed"}}
			continue
		}
		if isDup {
			results[i] = domain.BatchItemResult{Index: i, Status: fiber.StatusAccepted,
				EventID: existingID, Idempotent: true}
			continue
		}

		_, err = aggregation.NewSQL(aggregation.Sum, h.db).Ingest(c.UserContext(), *evt)
		if err != nil {
			results[i] = domain.BatchItemResult{Index: i, Status: fiber.StatusInternalServerError,
				Error: &domain.APIError{Code: "INTERNAL_ERROR", Message: err.Error()}}
			continue
		}

		_ = h.storeIdempotencyKey(c.UserContext(), evt.IdempotencyKey, evt.EventID)
		results[i] = domain.BatchItemResult{Index: i, Status: fiber.StatusAccepted, EventID: evt.EventID}
		periodsToRecompute[fmt.Sprintf("%s:%s:%s",
			evt.CustomerID, evt.MetricKey, evt.Timestamp.Format("2006-01"))] = true
	}

	for key := range periodsToRecompute {
		parts := strings.SplitN(key, ":", 3)
		if len(parts) == 3 {
			periodStart, _ := time.Parse("2006-01", parts[2])
			_, _ = h.db.Exec(c.UserContext(),
				`DELETE FROM usage_aggregates
				 WHERE customer_id = $1 AND metric_key = $2 AND period_start = $3`,
				parts[0], parts[1], periodStart,
			)
		}
	}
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

	// Validate granularity before interpolating into SQL.
	switch granularity {
	case "day", "week", "month":
	default:
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"granularity must be day, week, or month", "granularity")
	}

	from, err := time.Parse(time.RFC3339, fromStr)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"from must be ISO8601", "from")
	}
	to, err := time.Parse(time.RFC3339, toStr)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"to must be ISO8601", "to")
	}

	customerID := c.Query("customer_id")

	// granularity is validated above — safe to interpolate.
	q := fmt.Sprintf(`
		SELECT date_trunc('%s', timestamp) AS bucket,
		       COUNT(*)                    AS count,
		       COALESCE(SUM(value), 0)     AS total_value
		FROM events
		WHERE timestamp >= $1 AND timestamp < $2
	`, granularity)
	args := []any{from, to}
	if customerID != "" {
		q += fmt.Sprintf(` AND customer_id = $%d`, len(args)+1)
		args = append(args, customerID)
	}
	q += ` GROUP BY bucket ORDER BY bucket ASC`

	rows, err := h.db.Query(c.UserContext(), q, args...)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Query failed", "")
	}
	defer rows.Close()

	buckets := []domain.HistogramBucket{}
	for rows.Next() {
		var b domain.HistogramBucket
		var bucket time.Time
		if err := rows.Scan(&bucket, &b.Count, &b.TotalValue); err != nil {
			continue
		}
		b.Date = bucket.Format("2006-01-02")
		buckets = append(buckets, b)
	}

	return apperr.WriteJSON(c, fiber.StatusOK, domain.HistogramResponse{Buckets: buckets})
}

// List handles GET /v1/events.
func (h *Handler) List(c *fiber.Ctx) error {
	customerID    := c.Query("customer_id")
	metricKey     := c.Query("metric_key")
	cursor        := c.Query("cursor")
	timestampFrom := c.Query("timestamp_from")
	timestampTo   := c.Query("timestamp_to")

	limit := 50
	if ls := c.Query("limit"); ls != "" {
		if n, err := strconv.Atoi(ls); err == nil && n > 0 && n <= 200 {
			limit = n
		}
	}

	query := `SELECT id, customer_id, subscription_id, metric_key, value,
	           timestamp, received_at, properties, idempotency_key
	          FROM events WHERE 1=1`
	args := []any{}
	argIdx := 1

	if customerID != "" {
		query += fmt.Sprintf(` AND customer_id = $%d`, argIdx)
		args = append(args, customerID)
		argIdx++
	}
	if metricKey != "" {
		query += fmt.Sprintf(` AND metric_key = $%d`, argIdx)
		args = append(args, metricKey)
		argIdx++
	}
	if timestampFrom != "" {
		if ts, err := time.Parse(time.RFC3339, timestampFrom); err == nil {
			query += fmt.Sprintf(` AND timestamp >= $%d`, argIdx)
			args = append(args, ts)
			argIdx++
		}
	}
	if timestampTo != "" {
		if ts, err := time.Parse(time.RFC3339, timestampTo); err == nil {
			query += fmt.Sprintf(` AND timestamp < $%d`, argIdx)
			args = append(args, ts)
			argIdx++
		}
	}
	if cursor != "" {
		query += fmt.Sprintf(` AND id > $%d`, argIdx)
		args = append(args, cursor)
		argIdx++
	}
	query += fmt.Sprintf(` ORDER BY id ASC LIMIT $%d`, argIdx)
	args = append(args, limit+1)

	rows, err := h.db.Query(c.UserContext(), query, args...)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Query failed", "")
	}
	defer rows.Close()

	var events []domain.Event
	for rows.Next() {
		var ev domain.Event
		if err := rows.Scan(&ev.EventID, &ev.CustomerID, &ev.SubscriptionID, &ev.MetricKey,
			&ev.Value, &ev.Timestamp, &ev.ReceivedAt, &ev.Properties, &ev.IdempotencyKey); err != nil {
			continue
		}
		events = append(events, ev)
	}

	hasMore := len(events) > limit
	if hasMore {
		events = events[:limit]
	}
	var nextCursor string
	if hasMore && len(events) > 0 {
		nextCursor = events[len(events)-1].EventID
	}
	if events == nil {
		events = []domain.Event{}
	}
	return apperr.WriteJSON(c, fiber.StatusOK,
		domain.CursorPage[domain.Event]{Data: events, HasMore: hasMore, NextCursor: nextCursor})
}

// ── internal helpers ──────────────────────────────────────────────────────────

func (h *Handler) ingestOne(ctx context.Context, input domain.EventInput) (map[string]any, int, *domain.APIError) {
	evt, apiErr := validateInput(input)
	if apiErr != nil {
		return nil, fiber.StatusBadRequest, apiErr
	}

	isDup, existingID, err := h.checkIdempotency(ctx, evt.IdempotencyKey)
	if err != nil {
		return nil, fiber.StatusInternalServerError,
			&domain.APIError{Code: "INTERNAL_ERROR", Message: "Idempotency check failed"}
	}
	if isDup {
		h.metrics.EventsDeduped.Inc()
		return map[string]any{"event_id": existingID, "idempotent": true}, fiber.StatusAccepted, nil
	}

	payload, _ := json.Marshal(evt)
	_, err = h.db.Exec(ctx,
		`INSERT INTO event_queue (event_id, payload) VALUES ($1,$2)`,
		evt.EventID, payload,
	)
	if err != nil {
		return nil, fiber.StatusInternalServerError,
			&domain.APIError{Code: "INTERNAL_ERROR", Message: "Failed to enqueue event"}
	}

	_ = h.storeIdempotencyKey(ctx, evt.IdempotencyKey, evt.EventID)
	h.metrics.EventsIngested.WithLabelValues(evt.MetricKey, "accepted").Inc()
	return map[string]any{"event_id": evt.EventID, "status": "accepted"}, fiber.StatusAccepted, nil
}

func validateInput(input domain.EventInput) (*domain.Event, *domain.APIError) {
	if input.CustomerID == "" {
		return nil, &domain.APIError{Code: "VALIDATION_ERROR",
			Message: "customer_id is required", Field: "customer_id"}
	}
	if input.MetricKey == "" {
		return nil, &domain.APIError{Code: "VALIDATION_ERROR",
			Message: "metric_key is required", Field: "metric_key"}
	}
	if input.IdempotencyKey == "" {
		return nil, &domain.APIError{Code: "VALIDATION_ERROR",
			Message: "idempotency_key is required", Field: "idempotency_key"}
	}

	var ts time.Time
	if input.Timestamp == "" {
		ts = time.Now().UTC()
	} else {
		var err error
		ts, err = time.Parse(time.RFC3339, input.Timestamp)
		if err != nil {
			ts, err = time.Parse(time.RFC3339Nano, input.Timestamp)
			if err != nil {
				return nil, &domain.APIError{Code: "VALIDATION_ERROR",
					Message: "timestamp must be ISO8601", Field: "timestamp"}
			}
		}
	}

	return &domain.Event{
		EventID:        idgen.NewULID(),
		CustomerID:     input.CustomerID,
		SubscriptionID: input.SubscriptionID,
		MetricKey:      input.MetricKey,
		Value:          input.Value,
		Timestamp:      ts,
		ReceivedAt:     time.Now().UTC(),
		Properties:     input.Properties,
		IdempotencyKey: input.IdempotencyKey,
	}, nil
}

func (h *Handler) checkIdempotency(ctx context.Context, key string) (bool, string, error) {
	hash := idgen.HashKey(key)
	var eventID string
	err := h.db.QueryRow(ctx,
		`SELECT event_id FROM idempotency_keys WHERE key_hash = $1`, hash).Scan(&eventID)
	if err == pgx.ErrNoRows {
		return false, "", nil
	}
	if err != nil {
		return false, "", err
	}
	return true, eventID, nil
}

func (h *Handler) storeIdempotencyKey(ctx context.Context, key, eventID string) error {
	hash := idgen.HashKey(key)
	_, err := h.db.Exec(ctx,
		`INSERT INTO idempotency_keys (key_hash, event_id) VALUES ($1,$2) ON CONFLICT DO NOTHING`,
		hash, eventID,
	)
	return err
}
