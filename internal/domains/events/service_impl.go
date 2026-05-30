package events

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/abaxus/abaxus-api/internal/observability"
	"github.com/gofiber/fiber/v2"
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

func (s *eventService) Ingest(ctx context.Context, input domain.EventInput) (string, bool, error) {
	evt, apiErr := validateInput(input)
	if apiErr != nil {
		return "", false, apiErr
	}

	isDup, existingID, err := s.repo.CheckIdempotency(ctx, evt.IdempotencyKey)
	if err != nil {
		return "", false, &domain.APIError{Code: "INTERNAL_ERROR", Message: "Idempotency check failed"}
	}
	if isDup {
		s.metrics.EventsDeduped.Inc()
		return existingID, true, nil
	}

	payload, _ := json.Marshal(evt)
	if err := s.repo.EnqueueEvent(ctx, evt.EventID, payload); err != nil {
		return "", false, &domain.APIError{Code: "INTERNAL_ERROR", Message: "Failed to enqueue event"}
	}

	_ = s.repo.StoreIdempotencyKey(ctx, evt.IdempotencyKey, evt.EventID)
	s.metrics.EventsIngested.WithLabelValues(evt.MetricKey, "accepted").Inc()
	return evt.EventID, false, nil
}

func (s *eventService) IngestBatch(ctx context.Context, inputs []domain.EventInput) ([]domain.BatchItemResult, error) {
	results := make([]domain.BatchItemResult, len(inputs))
	for i, input := range inputs {
		eventID, idempotent, err := s.Ingest(ctx, input)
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
			results[i] = domain.BatchItemResult{Index: i, Status: fiber.StatusAccepted, EventID: eventID, Idempotent: idempotent}
		}
	}
	return results, nil
}

func (s *eventService) Backfill(ctx context.Context, inputs []domain.EventInput) ([]domain.BatchItemResult, error) {
	results := make([]domain.BatchItemResult, len(inputs))
	periodsToRecompute := make(map[string]bool)

	for i, input := range inputs {
		evt, apiErr := validateInput(input)
		if apiErr != nil {
			results[i] = domain.BatchItemResult{Index: i, Status: fiber.StatusBadRequest, Error: apiErr}
			continue
		}

		isDup, existingID, err := s.repo.CheckIdempotency(ctx, evt.IdempotencyKey)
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

		_ = s.repo.StoreIdempotencyKey(ctx, evt.IdempotencyKey, evt.EventID)
		results[i] = domain.BatchItemResult{Index: i, Status: fiber.StatusAccepted, EventID: evt.EventID}
		periodsToRecompute[fmt.Sprintf("%s:%s:%s",
			evt.CustomerID, evt.MetricKey, evt.Timestamp.Format("2006-01"))] = true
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
		nextCursor = evts[len(evts)-1].EventID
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

// validateInput parses and validates an EventInput, returning a ready-to-store Event.
// This is pure business logic with no I/O side effects.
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