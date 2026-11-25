// Package connectors exposes the HTTP connectors: OTLP metrics and JSON lines
// (what Fluent Bit, Fluentd and log shippers send). Both turn records into
// events and ingest them through the same service as POST /v1/events, so the
// same idempotency, late-event and conflict rules apply.
package connectors

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/connectors"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/events"
	"github.com/gofiber/fiber/v2"
)

const (
	chunkSize = 1000
	maxErrors = 20
)

// Handler serves the connector endpoints.
type Handler struct {
	svc   events.EventService
	sql   *SQLService
	files *FileService
	audit *audit.Writer
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	svc := events.NewService(app)
	return &Handler{
		svc:   svc,
		sql:   NewSQLService(app.DB, svc, app.Cfg.Security.EncryptionKey, app.Log),
		files: NewFileService(app.DB, svc, app.Cfg.Events.FileDropRoot, app.Log),
		audit: app.Audit,
	}
}

// Files returns the file source service, so main can run its watcher.
func (h *Handler) Files() *FileService { return h.files }

// SQL returns the SQL source service, so main can run its poller.
func (h *Handler) SQL() *SQLService { return h.sql }

// Summary counts what happened to a set of records.
type Summary struct {
	Received    int      `json:"received"`
	Accepted    int      `json:"accepted"`
	Duplicate   int      `json:"duplicate"`
	Quarantined int      `json:"quarantined"`
	Conflicts   int      `json:"conflicts"`
	Rejected    int      `json:"rejected"`
	Errors      []string `json:"errors,omitempty"`
}

func (s *Summary) addError(msg string) {
	s.Rejected++
	if len(s.Errors) < maxErrors {
		s.Errors = append(s.Errors, msg)
	}
}

// IngestEvents sends events through the service in chunks and tallies the
// outcomes. label names the origin of each event in error messages.
//
// It returns the first failure of the service itself (not of a single event).
// A caller that keeps a position, like the SQL poller, must not move it then.
func IngestEvents(ctx context.Context, svc events.EventService, evs []domain.EventInput, labels []string, s *Summary) error {
	var infra error
	for start := 0; start < len(evs); start += chunkSize {
		end := min(start+chunkSize, len(evs))
		results, err := svc.IngestBatch(ctx, evs[start:end])
		if err != nil {
			if infra == nil {
				infra = err
			}
			for range evs[start:end] {
				s.addError("ingest failed: " + err.Error())
			}
			continue
		}
		for _, r := range results {
			label := labels[start+r.Index]
			switch {
			case r.Conflict:
				s.Conflicts++
				if len(s.Errors) < maxErrors {
					s.Errors = append(s.Errors, label+": id reused with different content")
				}
			case r.Error != nil:
				s.addError(label + ": " + r.Error.Message)
			case r.Quarantined:
				s.Quarantined++
			case r.Idempotent:
				s.Duplicate++
			default:
				s.Accepted++
			}
		}
	}
	return infra
}

// OTLPMetrics handles POST /v1/otlp/v1/metrics (OTLP/HTTP, protobuf or JSON encoding).
// Point a collector's otlphttp exporter at <base>/v1/otlp with encoding: json
// and delta temporality. ?customer_attribute= names the attribute that holds
// the customer id (default customer_id).
func (h *Handler) OTLPMetrics(c *fiber.Ctx) error {
	body := c.Body()
	protobuf := false
	switch ct := strings.ToLower(c.Get(fiber.HeaderContentType)); {
	case strings.HasPrefix(ct, "application/json"):
	case strings.HasPrefix(ct, "application/x-protobuf"):
		protobuf = true
		var err error
		if body, err = protoToJSON(body); err != nil {
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "not an OTLP protobuf metrics export: "+err.Error(), "")
		}
	default:
		return apperr.WriteError(c, fiber.StatusUnsupportedMediaType, "UNSUPPORTED_MEDIA_TYPE",
			"send OTLP as application/x-protobuf or application/json", "")
	}
	res, err := connectors.ParseOTLPMetrics(body, c.Query("customer_attribute"))
	if err != nil {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", err.Error(), "")
	}
	var s Summary
	s.Received = len(res.Events) + len(res.Skipped)
	for _, msg := range res.Skipped {
		s.addError(msg)
	}
	labels := make([]string, len(res.Events))
	for i, e := range res.Events {
		labels[i] = e.Type
	}
	_ = IngestEvents(c.UserContext(), h.svc, res.Events, labels, &s)

	if s.Accepted+s.Duplicate+s.Quarantined == 0 && s.Rejected+s.Conflicts > 0 {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", strings.Join(s.Errors, "; "), "")
	}
	if protobuf {
		return otlpProtoResponse(c, s)
	}
	// OTLP's own response shape. Rejected points are reported, not retried.
	resp := fiber.Map{}
	if bad := s.Rejected + s.Conflicts; bad > 0 {
		resp["partialSuccess"] = fiber.Map{"rejectedDataPoints": bad, "errorMessage": strings.Join(s.Errors, "; ")}
	}
	return apperr.WriteJSON(c, fiber.StatusOK, resp)
}

// mappingFromQuery builds a Mapping from query parameters.
func mappingFromQuery(c *fiber.Ctx) connectors.Mapping {
	m := connectors.Mapping{
		ID: c.Query("id"), Subject: c.Query("subject"), Type: c.Query("type"), TypeName: c.Query("type_name"),
		Value: c.Query("value"), Time: c.Query("time"), Source: c.Query("source"), Subscription: c.Query("subscription"),
	}
	if p := c.Query("properties"); p != "" {
		m.Properties = strings.Split(p, ",")
	}
	return m
}

// Lines handles POST /v1/events/lines: one JSON record per line, or a JSON
// array of records. The mapping comes from the query string:
//
//	?id=request_id&subject=account.id&type_name=api_calls&value=bytes&time=ts&properties=region,model
//
// This is what Fluent Bit (http output, format json_lines), Fluentd (out_http,
// json_lines) and `curl --data-binary @file` send.
func (h *Handler) Lines(c *fiber.Ctx) error {
	m := mappingFromQuery(c)
	if err := m.Validate(); err != nil {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", err.Error(), "")
	}
	records, err := decodeRecords(c.Body())
	if err != nil {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", err.Error(), "")
	}

	var s Summary
	s.Received = len(records)
	evs := make([]domain.EventInput, 0, len(records))
	labels := make([]string, 0, len(records))
	for i, r := range records {
		ev, err := m.ToEvent(r)
		if err != nil {
			s.addError(fmt.Sprintf("record %d: %v", i+1, err))
			continue
		}
		evs = append(evs, ev)
		labels = append(labels, fmt.Sprintf("record %d", i+1))
	}
	_ = IngestEvents(c.UserContext(), h.svc, evs, labels, &s)
	return apperr.WriteJSON(c, fiber.StatusOK, s)
}

// decodeRecords reads a JSON array of objects or newline-delimited objects.
func decodeRecords(body []byte) ([]map[string]any, error) {
	body = bytes.TrimSpace(body)
	if len(body) == 0 {
		return nil, fmt.Errorf("empty body")
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if body[0] == '[' {
		var arr []map[string]any
		if err := dec.Decode(&arr); err != nil {
			return nil, fmt.Errorf("not a JSON array of objects: %w", err)
		}
		return arr, nil
	}
	var out []map[string]any
	for dec.More() {
		var rec map[string]any
		if err := dec.Decode(&rec); err != nil {
			return nil, fmt.Errorf("record %d is not a JSON object: %w", len(out)+1, err)
		}
		out = append(out, rec)
	}
	return out, nil
}

// CreateSQL handles POST /v1/connectors/sql. The connection string is encrypted
// and never returned. The query runs once to prove it works.
func (h *Handler) CreateSQL(c *fiber.Ctx) error {
	var in SQLSourceInput
	if !apperr.ReadJSON(c, &in) {
		return nil
	}
	src, err := h.sql.Create(c.UserContext(), in)
	var ie *InputError
	switch {
	case errors.As(err, &ie):
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", ie.Error(), "")
	case err != nil:
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Failed to save source", "")
	}
	h.audit.LogCtx(c.UserContext(), "connector.sql.created", "sql_source", src.ID, map[string]any{"name": src.Name})
	return apperr.WriteJSON(c, fiber.StatusCreated, src)
}

// ListSQL handles GET /v1/connectors/sql.
func (h *Handler) ListSQL(c *fiber.Ctx) error {
	list, err := h.sql.List(c.UserContext())
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, fiber.Map{"data": list})
}

// DeleteSQL handles DELETE /v1/connectors/sql/:id.
func (h *Handler) DeleteSQL(c *fiber.Ctx) error {
	if err := h.sql.Delete(c.UserContext(), c.Params("id")); err != nil {
		if errors.Is(err, ErrNotFound) {
			return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Source not found", "id")
		}
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Failed to delete source", "")
	}
	h.audit.LogCtx(c.UserContext(), "connector.sql.deleted", "sql_source", c.Params("id"), nil)
	return c.SendStatus(fiber.StatusNoContent)
}

// RunSQL handles POST /v1/connectors/sql/:id/run: poll once now.
func (h *Handler) RunSQL(c *fiber.Ctx) error {
	sum, err := h.sql.RunNow(c.UserContext(), c.Params("id"))
	switch {
	case errors.Is(err, ErrNotFound):
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Source not found", "id")
	case err != nil:
		return apperr.WriteError(c, fiber.StatusBadGateway, "SOURCE_ERROR", err.Error(), "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, sum)
}

// CreateFile handles POST /v1/connectors/files.
func (h *Handler) CreateFile(c *fiber.Ctx) error {
	var in FileSourceInput
	if !apperr.ReadJSON(c, &in) {
		return nil
	}
	src, err := h.files.Create(c.UserContext(), in)
	var ie *InputError
	switch {
	case errors.As(err, &ie):
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", ie.Error(), "")
	case err != nil:
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Failed to save source", "")
	}
	h.audit.LogCtx(c.UserContext(), "connector.file.created", "file_source", src.ID, map[string]any{"name": src.Name, "folder": src.Folder})
	return apperr.WriteJSON(c, fiber.StatusCreated, src)
}

// ListFile handles GET /v1/connectors/files.
func (h *Handler) ListFile(c *fiber.Ctx) error {
	list, err := h.files.List(c.UserContext())
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, fiber.Map{"data": list, "enabled": h.files.Enabled()})
}

// DeleteFile handles DELETE /v1/connectors/files/:id.
func (h *Handler) DeleteFile(c *fiber.Ctx) error {
	if err := h.files.Delete(c.UserContext(), c.Params("id")); err != nil {
		if errors.Is(err, ErrNotFound) {
			return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Source not found", "id")
		}
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Failed to delete source", "")
	}
	h.audit.LogCtx(c.UserContext(), "connector.file.deleted", "file_source", c.Params("id"), nil)
	return c.SendStatus(fiber.StatusNoContent)
}

// RunFile handles POST /v1/connectors/files/:id/run.
func (h *Handler) RunFile(c *fiber.Ctx) error {
	sum, err := h.files.RunNow(c.UserContext(), c.Params("id"))
	switch {
	case errors.Is(err, ErrNotFound):
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Source not found", "id")
	case err != nil:
		return apperr.WriteError(c, fiber.StatusBadGateway, "SOURCE_ERROR", err.Error(), "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, sum)
}
