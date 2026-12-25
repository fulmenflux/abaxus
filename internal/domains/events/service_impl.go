package events

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/abaxus/abaxus-api/internal/observability"
	"github.com/gofiber/fiber/v2"
)

// defaultPolicyTTL is how long a replica caches a metric's ingest policy.
const defaultPolicyTTL = 5 * time.Second

// Options tunes an eventService. The zero value is usable.
type Options struct {
	// HorizonDays: events older than this are quarantined on live ingest.
	// 0 disables the guard.
	HorizonDays int
	// PolicyTTL is the metric-policy cache lifetime. 0 uses the default;
	// negative disables the cache.
	PolicyTTL time.Duration
	// Now is the clock. nil uses time.Now.
	Now func() time.Time
	// Direct selects the write strategy: true stores and counts events in the
	// request (exactly-once, definitive duplicate answers), false queues them
	// for the worker.
	Direct bool
	// EnforceHardCaps refuses events that would pass a hard-cap budget.
	EnforceHardCaps bool
	// Flushers is the number of parallel group-commit loops in direct mode.
	Flushers int
	// Log, when set, selects the log strategy (tier M): events are written to
	// the raw-events log and acknowledged when durable there.
	Log logPublisher
}

type eventService struct {
	repo        EventRepository
	metrics     *observability.Metrics
	policies    *policyCache
	caps        *capCache // nil unless hard caps are enforced
	sink        sink
	horizonDays int
	now         func() time.Time
}

func newEventService(repo EventRepository, metrics *observability.Metrics, opts Options) *eventService {
	now := opts.Now
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	ttl := opts.PolicyTTL
	switch {
	case ttl == 0:
		ttl = defaultPolicyTTL
	case ttl < 0:
		ttl = 0
	}
	svc := &eventService{repo: repo, metrics: metrics, horizonDays: opts.HorizonDays, now: now}
	switch {
	case opts.Log != nil:
		svc.sink = newLogSink(opts.Log)
	case opts.Direct:
		svc.sink = &directSink{repo: repo, flushers: opts.Flushers}
	default:
		svc.sink = queueSink{repo: repo}
	}
	if opts.EnforceHardCaps {
		svc.caps = newCapCache(2*time.Second, now, repo.HardCap)
	}
	svc.policies = newPolicyCache(ttl, now, func(ctx context.Context, project, metric string) (metricPolicy, error) {
		skew, late, kind, err := repo.GetMetricPolicy(ctx, project, metric)
		return metricPolicy{clockSkewSeconds: skew, lateEventPolicy: late, kind: kind}, err
	})
	return svc
}

// DirectIngest reports whether the application should store events in the
// request. "auto" (the default) does so when the queue and the store share a
// Postgres database, which is what makes the exactly-once write possible.
func DirectIngest(app *container.App) bool {
	switch app.Cfg.Events.IngestMode {
	case config.IngestModeDirect:
		return true
	case config.IngestModeQueued:
		return false
	}
	_, canTx := app.EventStore.(eventstore.BatchWriter)
	return canTx && app.Cfg.Events.Queue.Backend != "kafka"
}

// NewService builds the event service from the application container.
func NewService(app *container.App) EventService {
	opts := Options{
		HorizonDays:     app.Cfg.Events.IdempotencyHorizonDays,
		Direct:          DirectIngest(app),
		Flushers:        app.Cfg.Events.IngestFlushers,
		EnforceHardCaps: app.Cfg.Events.EnforceHardCaps,
	}
	if app.Gateway != nil && app.Cfg.Events.IngestMode == config.IngestModeLog {
		opts.Log = app.Gateway
	}
	return newEventService(
		NewRepository(app.EventStore, app.Queue, app.DB),
		app.Metrics,
		opts,
	)
}

func (s *eventService) Backfill(ctx context.Context, inputs []domain.EventInput) ([]domain.BatchItemResult, error) {
	projectID := projectIDFrom(ctx)
	now := s.now()
	results := make([]domain.BatchItemResult, len(inputs))

	evts := make([]domain.Event, 0, len(inputs))
	idx := make([]int, 0, len(inputs)) // evts[k] came from inputs[idx[k]]
	ids := idgen.AcquireSeq()          // seq in input order, as in ingestMany
	defer ids.Release()
	for i := range inputs {
		evt, apiErr := validateInput(inputs[i], projectID, now)
		if apiErr != nil {
			results[i] = domain.BatchItemResult{Index: i, Status: fiber.StatusBadRequest, Error: apiErr}
			continue
		}
		evt.Seq = ids.Next()
		evts = append(evts, evt)
		idx = append(idx, i)
	}
	if len(evts) == 0 {
		return results, nil
	}

	res, err := s.repo.WriteDirect(ctx, evts, eventstore.WriteBackfill)
	if err != nil {
		for _, i := range idx {
			results[i] = domain.BatchItemResult{Index: i, Status: fiber.StatusInternalServerError,
				Error: &domain.APIError{Code: "INTERNAL_ERROR", Message: "Failed to store events"}}
		}
		return results, nil
	}
	for k, i := range idx {
		r := domain.BatchItemResult{Index: i, Status: fiber.StatusAccepted, EventID: evts[k].ID}
		switch res.Outcomes[k] {
		case eventstore.OutcomeDuplicate:
			r.Idempotent = true
		case eventstore.OutcomeConflict:
			r.Status, r.Conflict = fiber.StatusConflict, true
			r.Error = conflictError(evts[k].ID)
		}
		results[i] = r
	}
	return results, nil
}

func projectIDFrom(ctx context.Context) string {
	if id := middleware.ProjectIDFromContext(ctx); id != "" {
		return id
	}
	return "proj_default"
}

func conflictError(id string) *domain.APIError {
	return &domain.APIError{
		Code:    "IDEMPOTENCY_CONFLICT",
		Message: "event id " + id + " was already used with different content; the original event was kept",
		Field:   "id",
	}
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
