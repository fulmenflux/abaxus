package test

// e2e_outcome_metrics_test.go — covers ADR-006 (first-class outcome/agentic
// billing metrics): Metric.Kind validation and the OutcomePayload contract
// enforced at ingest time for kind="outcome" metrics.

import (
	"fmt"
	"net/http"
	"time"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestOutcomeMetricKind covers:
//   - kind defaults to "counter" when omitted (pre-ADR-006 behaviour unchanged)
//   - outcome-kind metrics must use aggregation_type count or unique_count
//   - events ingested against an outcome-kind metric require properties.outcome_type
//   - a valid outcome payload is accepted and aggregates normally
//   - unique_count on an outcome metric dedupes by agent_run_id
func (s *E2ESuite) TestOutcomeMetricKind() {
	t := s.T()
	now := time.Now().UTC()
	periodStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	periodEnd := periodStart.AddDate(0, 1, 0)

	type metricResp struct {
		Key  string `json:"key"`
		Kind string `json:"kind"`
	}

	s.Run("kind_defaults_to_counter", func() {
		var m metricResp
		s.post("/v1/metrics", map[string]any{
			"key": "plain_counter_metric", "display_name": "Plain Counter",
			"aggregation_type": "sum", "value_type": "decimal",
		}, &m)
		assert.Equal(t, "counter", m.Kind)
	})

	s.Run("outcome_metric_rejects_sum_aggregation", func() {
		req := s.jsonReq(http.MethodPost, "/v1/metrics", map[string]any{
			"key": "bad_outcome_metric", "display_name": "Bad Outcome Metric",
			"aggregation_type": "sum", "value_type": "decimal", "kind": "outcome",
		})
		var resp map[string]any
		status := s.do(req, &resp)
		assert.Equal(t, http.StatusBadRequest, status, "outcome metric must reject sum aggregation")
	})

	s.Run("invalid_kind_rejected", func() {
		req := s.jsonReq(http.MethodPost, "/v1/metrics", map[string]any{
			"key": "invalid_kind_metric", "display_name": "Invalid Kind",
			"aggregation_type": "count", "value_type": "decimal", "kind": "bogus",
		})
		var resp map[string]any
		status := s.do(req, &resp)
		assert.Equal(t, http.StatusBadRequest, status, "unknown kind must be rejected")
	})

	var outcomeMetric metricResp
	s.post("/v1/metrics", map[string]any{
		"key": "agent_resolutions", "display_name": "Agent Resolutions",
		"aggregation_type": "count", "value_type": "decimal", "kind": "outcome",
	}, &outcomeMetric)
	require.Equal(t, "outcome", outcomeMetric.Kind)

	s.Run("ingest_missing_outcome_type_rejected", func() {
		req := s.jsonReq(http.MethodPost, "/v1/events", map[string]any{
			"id":      "outcome-missing-1",
			"type":    "agent_resolutions",
			"subject": "cust_outcome_missing",
			"time":    now.Format(time.RFC3339),
			"data":    map[string]any{"value": "1", "properties": map[string]any{"agent_run_id": "run_1"}},
		})
		var resp map[string]any
		status := s.do(req, &resp)
		assert.Equal(t, http.StatusBadRequest, status, "outcome event without outcome_type must be rejected")
	})

	custID := "cust_outcome_valid"
	s.Run("ingest_valid_outcome_payload_accepted", func() {
		req := s.jsonReq(http.MethodPost, "/v1/events", map[string]any{
			"id":      "outcome-valid-1",
			"type":    "agent_resolutions",
			"subject": custID,
			"time":    now.Format(time.RFC3339),
			"data": map[string]any{"value": "1", "properties": map[string]any{
				"outcome_type": "resolved", "agent_run_id": "run_1", "model": "claude-sonnet-5",
			}},
		})
		var resp map[string]any
		status := s.do(req, &resp)
		require.Equal(t, http.StatusAccepted, status)
	})

	s.waitForEvents(custID, 1)

	s.Run("usage_counts_valid_outcome_event", func() {
		type usageResult struct {
			Value      decimal.Decimal `json:"value"`
			EventCount int64           `json:"event_count"`
		}
		var result usageResult
		s.postOK("/v1/usage/compute", map[string]any{
			"customer_id":     custID,
			"metric_key":      "agent_resolutions",
			"period_start":    periodStart.Format(time.RFC3339),
			"period_end":      periodEnd.Format(time.RFC3339),
			"idempotency_key": fmt.Sprintf("usage-%s", custID),
		}, &result)
		assert.Equal(t, "1", result.Value.String())
		assert.Equal(t, int64(1), result.EventCount)
	})

	var uniqueMetric metricResp
	s.post("/v1/metrics", map[string]any{
		"key": "agent_unique_runs", "display_name": "Agent Unique Runs",
		"aggregation_type": "unique_count", "value_type": "decimal", "kind": "outcome",
	}, &uniqueMetric)

	uniqueCust := "cust_outcome_unique"
	s.Run("unique_count_dedupes_by_agent_run_id", func() {
		for i, evtID := range []string{"outcome-unique-1", "outcome-unique-2"} {
			req := s.jsonReq(http.MethodPost, "/v1/events", map[string]any{
				"id":      evtID,
				"type":    "agent_unique_runs",
				"subject": uniqueCust,
				"time":    now.Format(time.RFC3339),
				"data": map[string]any{"value": "1", "properties": map[string]any{
					"outcome_type": "resolved", "agent_run_id": "run_shared", "model": "claude-sonnet-5",
				}},
			})
			var resp map[string]any
			status := s.do(req, &resp)
			require.Equal(t, http.StatusAccepted, status, "event %d", i)
		}

		s.waitForEvents(uniqueCust, 2)

		type usageResult struct {
			Value      decimal.Decimal `json:"value"`
			EventCount int64           `json:"event_count"`
		}
		var result usageResult
		s.postOK("/v1/usage/compute", map[string]any{
			"customer_id":     uniqueCust,
			"metric_key":      "agent_unique_runs",
			"period_start":    periodStart.Format(time.RFC3339),
			"period_end":      periodEnd.Format(time.RFC3339),
			"idempotency_key": fmt.Sprintf("usage-%s", uniqueCust),
		}, &result)
		assert.Equal(t, "1", result.Value.String(), "two events sharing agent_run_id must dedupe to 1")
		assert.Equal(t, int64(2), result.EventCount, "event_count still reflects raw event count")
	})
}
