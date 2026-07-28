package events

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/abaxus/abaxus-api/internal/observability"
	"github.com/gofiber/fiber/v2"
)

// Ingest outcomes, returned by EventService.Ingest as the status string.
const (
	StatusAccepted    = "accepted"
	StatusIdempotent  = "idempotent"
	StatusQuarantined = "quarantined"
)

type eventService struct {
	repo    EventRepository
	metrics *observability.Metrics
}

func newEventService(repo EventRepository, metrics *observability.Metrics) EventService {
	return &eventService{repo: repo, metrics: metrics}
}

// NewEventService is the exported constructor for use outside this package
// (e.g. the ingest subscriber worker).
func NewEventService(repo EventRepository, metrics *observability.Metrics) EventService {
	return newEventService(repo, metrics)
}

func (s *eventService) Ingest(ctx context.Context, input domain.EventInput, source string) (string, string, error) {
	projectID := middleware.ProjectIDFromContext(ctx)
	if projectID == "" {
		projectID = "proj_default"
	}

	evt, apiErr := validateInput(input, source, projectID)
	if apiErr != nil {
		return "", "", apiErr
	}

	clockSkewSeconds, lateEventPolicy, metricKind, err := s.repo.GetMetricPolicy(ctx, projectID, evt.Type)
	if err != nil {
		// Metric not registered (or lookup failed) — fall back to config
		// defaults. Metric pre-registration isn't required at ingest time.
		clockSkewSeconds = config.DefaultClockSkewToleranceSeconds
		lateEventPolicy = config.DefaultLateEventPolicy
		metricKind = config.DefaultMetricKind
	}

	if metricKind == config.MetricKindOutcome {
		var outcome domain.OutcomePayload
		if err := json.Unmarshal(evt.Data.Properties, &outcome); err != nil || outcome.OutcomeType == "" {
			return "", "", &domain.APIError{Code: "VALIDATION_ERROR",
				Message: "properties.outcome_type is required for outcome-kind metrics", Field: "data.properties.outcome_type"}
		}
	}

	now := time.Now().UTC()
	if evt.Time.After(now.Add(time.Duration(clockSkewSeconds) * time.Second)) {
		return "", "", &domain.APIError{Code: "VALIDATION_ERROR",
			Message: fmt.Sprintf("time is more than %ds ahead of server time (clock-skew tolerance exceeded)", clockSkewSeconds),
			Field:   "time"}
	}

	if isLatePeriod(evt.Time, now) {
		switch lateEventPolicy {
		case config.LateEventReject:
			return "", "", &domain.APIError{Code: "VALIDATION_ERROR",
				Message: "event's billing period has closed and late_event_policy is reject", Field: "time"}
		case config.LateEventQuarantine:
			if err := s.repo.QuarantineEvent(ctx, *evt, "late event; late_event_policy=quarantine"); err != nil {
				return "", "", &domain.APIError{Code: "INTERNAL_ERROR", Message: "Failed to quarantine event"}
			}
			s.metrics.EventsIngested.WithLabelValues(evt.Type, "quarantined").Inc()
			return evt.ID, StatusQuarantined, nil
		case config.LateEventRouteToNextPeriod:
			currentPeriodStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
			evt.AggregationPeriodOverride = &currentPeriodStart
		default: // accept_into_open_period — no-op, aggregates into its own reopened period.
		}
	}

	isDup, existingID, err := s.repo.CheckIdempotency(ctx, projectID, evt.Source, evt.ID)
	if err != nil {
		return "", "", &domain.APIError{Code: "INTERNAL_ERROR", Message: "Idempotency check failed"}
	}
	if isDup {
		s.metrics.EventsDeduped.Inc()
		return existingID, StatusIdempotent, nil
	}

	payload, _ := json.Marshal(evt)
	if err := s.repo.EnqueueEvent(ctx, evt.ID, payload); err != nil {
		return "", "", &domain.APIError{Code: "INTERNAL_ERROR", Message: "Failed to enqueue event"}
	}

	_ = s.repo.StoreIdempotencyKey(ctx, projectID, evt.Source, evt.ID, evt.ID)
	s.metrics.EventsIngested.WithLabelValues(evt.Type, "accepted").Inc()
	return evt.ID, StatusAccepted, nil
}

func (s *eventService) IngestBatch(ctx context.Context, inputs []domain.EventInput, source string) ([]domain.BatchItemResult, error) {
	results := make([]domain.BatchItemResult, len(inputs))
	for i, input := range inputs {
		eventID, ingestStatus, err := s.Ingest(ctx, input, source)
		if err != nil {
			status := fiber.StatusInternalServerError
			apiErr, ok := err.(*domain.APIError)
			if ok && apiErr.Code == "VALIDATION_ERROR" {
				status = fiber.StatusBadRequest
			}
			if !ok {
				apiErr = &domain.APIError{Code: "INTERNAL_ERROR", Message: err.Error()}
			}
			results[i] = domain.BatchItemResult{Index: i, Status: status, Error: apiErr}
		} else {
			results[i] = domain.BatchItemResult{
				Index:       i,
				Status:      fiber.StatusAccepted,
				EventID:     eventID,
				Idempotent:  ingestStatus == StatusIdempotent,
				Quarantined: ingestStatus == StatusQuarantined,
			}
		}
	}
	return results, nil
}

// isLatePeriod reports whether eventTime falls in a calendar month earlier
// than now's — i.e. the event's billing period has already closed (ADR-002).
func isLatePeriod(eventTime, now time.Time) bool {
	eventPeriodStart := time.Date(eventTime.Year(), eventTime.Month(), 1, 0, 0, 0, 0, time.UTC)
	currentPeriodStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	return eventPeriodStart.Before(currentPeriodStart)
}

func (s *eventService) Backfill(ctx context.Context, inputs []domain.EventInput) ([]domain.BatchItemResult, error) {
	projectID := middleware.ProjectIDFromContext(ctx)
	if projectID == "" {
		projectID = "proj_default"
	}

	results := make([]domain.BatchItemResult, len(inputs))
	periodsToRecompute := make(map[string]bool)

	for i, input := range inputs {
		evt, apiErr := validateInput(input, SourceBackfill, projectID)
		if apiErr != nil {
			results[i] = domain.BatchItemResult{Index: i, Status: fiber.StatusBadRequest, Error: apiErr}
			continue
		}

		isDup, existingID, err := s.repo.CheckIdempotency(ctx, projectID, evt.Source, evt.ID)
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

		if err := s.repo.IngestEventDirect(ctx, *evt); err != nil {
			results[i] = domain.BatchItemResult{Index: i, Status: fiber.StatusInternalServerError,
				Error: &domain.APIError{Code: "INTERNAL_ERROR", Message: err.Error()}}
			continue
		}

		_ = s.repo.StoreIdempotencyKey(ctx, projectID, evt.Source, evt.ID, evt.ID)
		results[i] = domain.BatchItemResult{Index: i, Status: fiber.StatusAccepted, EventID: evt.ID}
		periodsToRecompute[fmt.Sprintf("%s:%s:%s",
			evt.Subject, evt.Type, evt.Time.Format("2006-01"))] = true
	}

	for key := range periodsToRecompute {
		parts := strings.SplitN(key, ":", 3)
		if len(parts) == 3 {
			periodStart, _ := time.Parse("2006-01", parts[2])
			_ = s.repo.InvalidateUsageAggregates(ctx, parts[0], parts[1], periodStart)
		}
	}
	return results, nil
}

func (s *eventService) List(ctx context.Context, f ListFilter) (domain.CursorPage[domain.Event], error) {
	evts, err := s.repo.List(ctx, f)
	if err != nil {
		return domain.CursorPage[domain.Event]{}, err
	}

	hasMore := len(evts) > f.Limit
	if hasMore {
		evts = evts[:f.Limit]
	}
	var nextCursor string
	if hasMore && len(evts) > 0 {
		nextCursor = evts[len(evts)-1].Seq
	}
	if evts == nil {
		evts = []domain.Event{}
	}
	return domain.CursorPage[domain.Event]{Data: evts, HasMore: hasMore, NextCursor: nextCursor}, nil
}

func (s *eventService) Histogram(ctx context.Context, from, to time.Time, granularity, customerID, metricKey, outcomeType string) (domain.HistogramResponse, error) {
	buckets, err := s.repo.Histogram(ctx, HistogramFilter{
		From:        from,
		To:          to,
		Granularity: granularity,
		CustomerID:  customerID,
		MetricKey:   metricKey,
		OutcomeType: outcomeType,
		ProjectID:   middleware.ProjectIDFromContext(ctx),
	})
	if err != nil {
		return domain.HistogramResponse{}, err
	}
	if buckets == nil {
		buckets = []domain.HistogramBucket{}
	}
	return domain.HistogramResponse{Buckets: buckets}, nil
}

// validateInput parses and validates a CloudEvents EventInput envelope,
// returning a ready-to-store Event. This is pure business logic with no I/O
// side effects. source is server-assigned by the caller (ADR-005) and
// projectID comes from the authenticated API key's context.
func validateInput(input domain.EventInput, source, projectID string) (*domain.Event, *domain.APIError) {
	if input.Subject == "" {
		return nil, &domain.APIError{Code: "VALIDATION_ERROR",
			Message: "subject is required", Field: "subject"}
	}
	if input.Type == "" {
		return nil, &domain.APIError{Code: "VALIDATION_ERROR",
			Message: "type is required", Field: "type"}
	}
	if input.ID == "" {
		return nil, &domain.APIError{Code: "VALIDATION_ERROR",
			Message: "id is required", Field: "id"}
	}

	specVersion := input.SpecVersion
	if specVersion == "" {
		specVersion = "1.0"
	} else if specVersion != "1.0" {
		return nil, &domain.APIError{Code: "VALIDATION_ERROR",
			Message: "specversion must be 1.0", Field: "specversion"}
	}

	var ts time.Time
	if input.Time == "" {
		ts = time.Now().UTC()
	} else {
		var err error
		ts, err = time.Parse(time.RFC3339, input.Time)
		if err != nil {
			ts, err = time.Parse(time.RFC3339Nano, input.Time)
			if err != nil {
				return nil, &domain.APIError{Code: "VALIDATION_ERROR",
					Message: "time must be ISO8601", Field: "time"}
			}
		}
	}

	return &domain.Event{
		Seq:         idgen.NewULID(),
		ID:          input.ID,
		Source:      source,
		SpecVersion: specVersion,
		Type:        input.Type,
		Subject:     input.Subject,
		Time:        ts,
		ReceivedAt:  time.Now().UTC(),
		ProjectID:   projectID,
		Data:        input.Data,
	}, nil
}
