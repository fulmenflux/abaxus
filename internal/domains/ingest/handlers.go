// Package ingest exposes read-only views of the ingestion pipeline's health:
// queue state, quarantined events and idempotency conflicts. It writes nothing.
// See docs/ingest.md.
package ingest

import (
	"context"
	"encoding/json"
	"strconv"
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Handler serves /v1/ingest/*.
type Handler struct {
	db *pgxpool.Pool
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler { return &Handler{db: app.DB} }

// QueueStatus counts event_queue rows by state. The queue is shared by every
// project on the instance, so these numbers are instance-wide.
type QueueStatus struct {
	Pending int64 `json:"pending"`
	Failed  int64 `json:"failed"`
	Dead    int64 `json:"dead"`
	// OldestPendingSeconds is the age of the oldest pending message (0 when empty).
	OldestPendingSeconds int64 `json:"oldest_pending_seconds"`
}

// Status is the response of GET /v1/ingest/status.
type Status struct {
	Window            string      `json:"window"`
	Events            int64       `json:"events"`
	Quarantined       int64       `json:"quarantined"`
	Conflicts         int64       `json:"conflicts"`
	LastEventAt       *time.Time  `json:"last_event_at,omitempty"`
	QuarantineReasons []Reason    `json:"quarantine_reasons"`
	Queue             QueueStatus `json:"queue"`
}

// Reason is a quarantine reason and its count.
type Reason struct {
	Reason string `json:"reason"`
	Count  int64  `json:"count"`
}

// Anomaly is one idempotency conflict: an id reused with different content.
type Anomaly struct {
	ID         int64           `json:"id"`
	Source     string          `json:"source"`
	EventID    string          `json:"event_id"`
	Kind       string          `json:"kind"`
	DetectedAt time.Time       `json:"detected_at"`
	Payload    json.RawMessage `json:"payload"`
}

// QuarantinedEvent is an event held back by a policy and not counted.
type QuarantinedEvent struct {
	Seq           string          `json:"seq"`
	ID            string          `json:"id"`
	Source        string          `json:"source"`
	Type          string          `json:"type"`
	Subject       string          `json:"subject"`
	Value         string          `json:"value"`
	Time          time.Time       `json:"time"`
	Reason        string          `json:"reason"`
	QuarantinedAt time.Time       `json:"quarantined_at"`
	Properties    json.RawMessage `json:"properties,omitempty"`
}

func limitParam(c *fiber.Ctx) int {
	if n, err := strconv.Atoi(c.Query("limit")); err == nil && n > 0 && n <= 200 {
		return n
	}
	return 50
}

// Status handles GET /v1/ingest/status?hours=24.
func (h *Handler) Status(c *fiber.Ctx) error {
	hours := 24
	if n, err := strconv.Atoi(c.Query("hours")); err == nil {
		hours = n
	}
	st, err := h.Snapshot(c.UserContext(), hours)
	if err != nil {
		return internalErr(c)
	}
	return apperr.WriteJSON(c, fiber.StatusOK, st)
}

// Snapshot reads the ingestion health for the last hours (1 to 2160, default 24).
func (h *Handler) Snapshot(ctx context.Context, hours int) (Status, error) {
	project := middleware.ProjectIDFromContext(ctx)
	if hours <= 0 || hours > 24*90 {
		hours = 24
	}
	since := time.Now().UTC().Add(-time.Duration(hours) * time.Hour)
	st := Status{Window: strconv.Itoa(hours) + "h", QuarantineReasons: []Reason{}}

	if err := h.db.QueryRow(ctx,
		`SELECT count(*), max(received_at) FROM events WHERE ($1 = '' OR project_id = $1) AND event_time >= $2`,
		project, since).Scan(&st.Events, &st.LastEventAt); err != nil {
		return st, err
	}
	if err := h.db.QueryRow(ctx,
		`SELECT count(*) FROM ingest_anomalies WHERE ($1 = '' OR project_id = $1) AND detected_at >= $2`,
		project, since).Scan(&st.Conflicts); err != nil {
		return st, err
	}
	rows, err := h.db.Query(ctx,
		`SELECT reason, count(*) FROM quarantined_events
		  WHERE ($1 = '' OR project_id = $1) AND quarantined_at >= $2 GROUP BY reason ORDER BY 2 DESC`,
		project, since)
	if err != nil {
		return st, err
	}
	defer rows.Close()
	for rows.Next() {
		var r Reason
		if err := rows.Scan(&r.Reason, &r.Count); err != nil {
			return st, err
		}
		st.Quarantined += r.Count
		st.QuarantineReasons = append(st.QuarantineReasons, r)
	}
	if err := rows.Err(); err != nil {
		return st, err
	}
	st.Queue, err = h.queue(ctx)
	return st, err
}

func (h *Handler) queue(ctx context.Context) (QueueStatus, error) {
	var q QueueStatus
	err := h.db.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE status = 'pending'),
		       count(*) FILTER (WHERE status = 'failed'),
		       count(*) FILTER (WHERE status = 'dead'),
		       COALESCE(EXTRACT(EPOCH FROM now() - min(created_at) FILTER (WHERE status = 'pending')), 0)::bigint
		  FROM event_queue WHERE status IN ('pending','failed','dead')`).
		Scan(&q.Pending, &q.Failed, &q.Dead, &q.OldestPendingSeconds)
	return q, err
}

// Anomalies handles GET /v1/ingest/anomalies.
func (h *Handler) Anomalies(c *fiber.Ctx) error {
	ctx := c.UserContext()
	rows, err := h.db.Query(ctx,
		`SELECT id, source, event_id, kind, detected_at, payload FROM ingest_anomalies
		  WHERE ($1 = '' OR project_id = $1) ORDER BY detected_at DESC LIMIT $2`,
		middleware.ProjectIDFromContext(ctx), limitParam(c))
	if err != nil {
		return internalErr(c)
	}
	defer rows.Close()
	out := []Anomaly{}
	for rows.Next() {
		var a Anomaly
		if err := rows.Scan(&a.ID, &a.Source, &a.EventID, &a.Kind, &a.DetectedAt, &a.Payload); err != nil {
			return internalErr(c)
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return internalErr(c)
	}
	return apperr.WriteJSON(c, fiber.StatusOK, fiber.Map{"data": out})
}

// Quarantine handles GET /v1/ingest/quarantine.
func (h *Handler) Quarantine(c *fiber.Ctx) error {
	ctx := c.UserContext()
	rows, err := h.db.Query(ctx,
		`SELECT seq, id, source, type, subject, value::text, event_time, reason, quarantined_at, properties
		   FROM quarantined_events WHERE ($1 = '' OR project_id = $1)
		  ORDER BY quarantined_at DESC LIMIT $2`,
		middleware.ProjectIDFromContext(ctx), limitParam(c))
	if err != nil {
		return internalErr(c)
	}
	defer rows.Close()
	out := []QuarantinedEvent{}
	for rows.Next() {
		var q QuarantinedEvent
		if err := rows.Scan(&q.Seq, &q.ID, &q.Source, &q.Type, &q.Subject, &q.Value, &q.Time,
			&q.Reason, &q.QuarantinedAt, &q.Properties); err != nil {
			return internalErr(c)
		}
		out = append(out, q)
	}
	if err := rows.Err(); err != nil {
		return internalErr(c)
	}
	return apperr.WriteJSON(c, fiber.StatusOK, fiber.Map{"data": out})
}

func internalErr(c *fiber.Ctx) error {
	return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
}
