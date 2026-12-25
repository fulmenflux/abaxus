package events

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/gofiber/fiber/v2"
	"github.com/shopspring/decimal"
)

// result is the per-event outcome of the ingest pipeline.
type result struct {
	eventID string
	status  string
	err     *domain.APIError
}

func (s *eventService) Ingest(ctx context.Context, input domain.EventInput) (string, string, error) {
	r := s.ingestMany(ctx, []domain.EventInput{input})[0]
	if r.err != nil {
		return "", "", r.err
	}
	return r.eventID, r.status, nil
}

func (s *eventService) IngestBatch(ctx context.Context, inputs []domain.EventInput) ([]domain.BatchItemResult, error) {
	rs := s.ingestMany(ctx, inputs)
	out := make([]domain.BatchItemResult, len(rs))
	for i, r := range rs {
		switch {
		case r.err != nil:
			out[i] = domain.BatchItemResult{Index: i, Status: errorStatus(r.err.Code), Error: r.err}
		default:
			out[i] = domain.BatchItemResult{
				Index:       i,
				Status:      fiber.StatusAccepted,
				EventID:     r.eventID,
				Idempotent:  r.status == StatusIdempotent,
				Quarantined: r.status == StatusQuarantined,
			}
		}
	}
	return out, nil
}

// ingestMany is the one ingest pipeline behind the single and batch endpoints:
//
//  1. validate, then apply metric policy (clock skew, horizon, late events);
//  2. hand what remains to the sink in ONE call, which either stores and counts
//     it (direct mode) or durably queues it for the worker (queued mode).
//
// Two events racing with the same identity both reach the sink; exactly one is
// counted, because the key claim is the single arbiter wherever it happens.
func (s *eventService) ingestMany(ctx context.Context, inputs []domain.EventInput) []result {
	out := make([]result, len(inputs))
	projectID := projectIDFrom(ctx)
	now := s.now()

	evts := make([]domain.Event, 0, len(inputs))
	idx := make([]int, 0, len(inputs)) // evts[k] came from inputs[idx[k]]
	// One Seq per batch: seq increases in input order, which is how equal
	// event times are ordered (aggregation "last", cursor paging).
	ids := idgen.AcquireSeq()
	defer ids.Release()
	// A batch usually holds a handful of metric types: each policy is read
	// from the shared cache once per batch, not once per event.
	policies := make(map[string]metricPolicy, 4)
	// Events over a hard cap are refused unless they are already stored (a
	// retry of an event that was counted). They wait here, in input order,
	// and are checked with one lookup after the loop instead of a query each.
	var capped []cappedEvent
	for i := range inputs {
		ev, apiErr := validateInput(inputs[i], projectID, now)
		if apiErr != nil {
			out[i] = result{err: apiErr}
			continue
		}
		ev.Seq = ids.Next()
		evt := &ev
		pol, ok := policies[evt.Type]
		if !ok {
			var err error
			if pol, err = s.policies.get(ctx, projectID, evt.Type); err != nil {
				out[i] = result{err: &domain.APIError{Code: "INTERNAL_ERROR", Message: "Failed to load metric policy"}}
				continue
			}
			policies[evt.Type] = pol
		}
		if apiErr := s.applyPolicy(ctx, evt, pol, now, &out[i]); apiErr != nil {
			out[i] = result{err: apiErr}
			continue
		}
		if out[i].status != "" { // handled by policy (quarantined)
			continue
		}
		if s.caps != nil {
			if ok, st, err := s.caps.admit(ctx, evt); err == nil && !ok {
				capped = append(capped, cappedEvent{at: len(evts), limit: st.Limit})
			}
		}
		evts = append(evts, ev)
		idx = append(idx, i)
	}
	if len(capped) > 0 {
		evts, idx = s.refuseCapped(ctx, evts, idx, capped, out)
	}
	if len(evts) == 0 {
		return out
	}

	outcomes, err := s.sink.submit(ctx, evts)
	if err != nil {
		for _, i := range idx {
			out[i] = result{err: &domain.APIError{Code: "INTERNAL_ERROR", Message: "Failed to store event"}}
		}
		return out
	}
	for k, i := range idx {
		o := outcomes[k]
		switch o.status {
		case StatusConflict:
			out[i] = result{err: conflictError(evts[k].ID)}
			s.count(evts[k].Type, StatusConflict)
		case StatusIdempotent:
			out[i] = result{eventID: o.eventID, status: StatusIdempotent}
			s.metrics.EventsDeduped.Inc()
		default:
			out[i] = result{eventID: o.eventID, status: StatusAccepted}
			s.count(evts[k].Type, StatusAccepted)
		}
	}
	return out
}

// applyPolicy enforces the metric's clock-skew, horizon and late-event rules.
// It returns a validation error to reject the event, or sets res.status to
// StatusQuarantined after setting the event aside. It may set the aggregation
// period override for route_to_next_period.
func (s *eventService) applyPolicy(ctx context.Context, evt *domain.Event, pol metricPolicy, now time.Time, res *result) *domain.APIError {
	if pol.kind == config.MetricKindOutcome {
		var outcome domain.OutcomePayload
		if err := json.Unmarshal(evt.Data.Properties, &outcome); err != nil || outcome.OutcomeType == "" {
			return &domain.APIError{Code: "VALIDATION_ERROR",
				Message: "properties.outcome_type is required for outcome-kind metrics", Field: "data.properties.outcome_type"}
		}
	}

	if evt.Time.After(now.Add(time.Duration(pol.clockSkewSeconds) * time.Second)) {
		return &domain.APIError{Code: "VALIDATION_ERROR",
			Message: fmt.Sprintf("time is more than %ds ahead of server time (clock-skew tolerance exceeded)", pol.clockSkewSeconds),
			Field:   "time"}
	}

	// Closed-period guard: idempotency keys are kept for the horizon, so an
	// event older than that could be a replay whose key was already purged.
	// Setting it aside, whatever the metric's late-event policy, is what keeps
	// "counted at most once" true beyond the horizon.
	if s.horizonDays > 0 && evt.Time.Before(now.AddDate(0, 0, -s.horizonDays)) {
		return s.quarantine(ctx, evt, res, fmt.Sprintf("event is older than the idempotency horizon (%d days)", s.horizonDays))
	}

	if isLatePeriod(evt.Time, now) {
		switch pol.lateEventPolicy {
		case config.LateEventReject:
			return &domain.APIError{Code: "VALIDATION_ERROR",
				Message: "event's billing period has closed and late_event_policy is reject", Field: "time"}
		case config.LateEventQuarantine:
			return s.quarantine(ctx, evt, res, "late event; late_event_policy=quarantine")
		case config.LateEventRouteToNextPeriod:
			start := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
			evt.AggregationPeriodOverride = &start
		default: // accept_into_open_period: aggregates into its own reopened period.
		}
	}
	return nil
}

func (s *eventService) quarantine(ctx context.Context, evt *domain.Event, res *result, reason string) *domain.APIError {
	if err := s.repo.QuarantineEvent(ctx, *evt, reason); err != nil {
		return &domain.APIError{Code: "INTERNAL_ERROR", Message: "Failed to quarantine event"}
	}
	s.count(evt.Type, StatusQuarantined)
	*res = result{eventID: evt.ID, status: StatusQuarantined}
	return nil
}

func (s *eventService) count(metric, status string) {
	s.metrics.EventsIngested.WithLabelValues(metric, status).Inc()
}

// isLatePeriod reports whether eventTime falls in a calendar month earlier
// than now's, i.e. the event's billing period has already closed (ADR-002).
func isLatePeriod(eventTime, now time.Time) bool {
	eventPeriodStart := time.Date(eventTime.Year(), eventTime.Month(), 1, 0, 0, 0, 0, time.UTC)
	currentPeriodStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	return eventPeriodStart.Before(currentPeriodStart)
}

// errorStatus is the HTTP status for an ingest error code.
func errorStatus(code string) int {
	switch code {
	case "VALIDATION_ERROR":
		return fiber.StatusBadRequest
	case "IDEMPOTENCY_CONFLICT":
		return fiber.StatusConflict
	case CapCode:
		return fiber.StatusTooManyRequests
	}
	return fiber.StatusInternalServerError
}

// alreadyStored reports whether the event's identity is already known. A cap
// must refuse new usage, not a producer's retry of an event that was accepted
// before the cap was reached: that retry is answered "duplicate" as always.
// cappedEvent is an event the hard cap refused, pending the check whether it
// is already stored. at is its position in the batch's evts.
type cappedEvent struct {
	at    int
	limit decimal.Decimal
}

// refuseCapped answers the capped events that are not already stored with
// the cap error and removes them from the batch, keeping the order of the
// rest. An already stored event stays: the sink answers it as a duplicate,
// and a retry of a counted event is never refused. One lookup covers all of
// them. If the lookup fails, they are refused: the cap holds.
func (s *eventService) refuseCapped(ctx context.Context, evts []domain.Event, idx []int, capped []cappedEvent, out []result) ([]domain.Event, []int) {
	refs := make([]eventstore.KeyRef, len(capped))
	for j, c := range capped {
		e := &evts[c.at]
		refs[j] = eventstore.KeyRef{ProjectID: e.ProjectID, Source: e.Source, ID: e.ID}
	}
	known, err := s.repo.LookupKeys(ctx, refs)
	if err != nil {
		known = nil
	}
	refused := make(map[int]bool, len(capped))
	for j, c := range capped {
		if _, stored := known[refs[j]]; stored {
			continue
		}
		e := &evts[c.at]
		out[idx[c.at]] = result{err: &domain.APIError{Code: CapCode, Field: "subject",
			Message: fmt.Sprintf("customer %s is at its hard cap of %s for %s this month", e.Subject, c.limit.String(), e.Type)}}
		s.count(e.Type, "capped")
		refused[c.at] = true
	}
	if len(refused) == 0 {
		return evts, idx
	}
	k := 0
	for j := range evts {
		if refused[j] {
			continue
		}
		evts[k], idx[k] = evts[j], idx[j]
		k++
	}
	return evts[:k], idx[:k]
}
