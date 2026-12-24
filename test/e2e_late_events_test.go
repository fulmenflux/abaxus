package test

// e2e_late_events_test.go — covers ADR-002 (clock-skew tolerance, late-event
// policy) and ADR-009 (POST /v1/usage/verify) against the real HTTP + worker
// pipeline (same E2ESuite used by e2e_test.go).

import (
	"fmt"
	"net/http"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestClockSkewAndLateEventPolicy covers:
//   - clock-skew tolerance rejects far-future event times
//   - late_event_policy=reject rejects events in a closed period
//   - late_event_policy=quarantine diverts events instead of aggregating them
//   - late_event_policy=route_to_next_period aggregates a late event into the
//     *current* period while leaving its stored time untouched
//   - late_event_policy=accept_into_open_period (default) aggregates a late
//     event into its own (reopened) past period — today's pre-ADR-002 behaviour
//   - out-of-order-within-period arrival does not change the aggregate
func (s *E2ESuite) TestClockSkewAndLateEventPolicy() {
	t := s.T()
	now := time.Now().UTC()

	type metricResp struct {
		Key string `json:"key"`
	}

	// ── clock-skew: default 300s tolerance rejects an event ~1h in the future ──

	s.Run("clock_skew_rejects_far_future_event", func() {
		var m metricResp
		s.post("/v1/metrics", map[string]any{
			"key": "skew_metric", "display_name": "Skew Metric",
			"aggregation_type": "sum", "value_type": "decimal",
		}, &m)

		req := s.jsonReq(http.MethodPost, "/v1/events", map[string]any{
			"id":      "skew-evt-1",
			"type":    "skew_metric",
			"subject": "cust_skew",
			"time":    now.Add(1 * time.Hour).Format(time.RFC3339),
			"data":    map[string]any{"value": "1"},
		})
		var resp map[string]any
		status := s.do(req, &resp)
		assert.Equal(t, http.StatusBadRequest, status, "event >tolerance ahead of now must be rejected")
	})

	// ── late_event_policy=reject ────────────────────────────────────────────

	s.Run("late_event_reject_rejects_closed_period_event", func() {
		var m metricResp
		s.post("/v1/metrics", map[string]any{
			"key": "reject_metric", "display_name": "Reject Metric",
			"aggregation_type": "sum", "value_type": "decimal",
			"late_event_policy": "reject",
		}, &m)

		twoMonthsAgo := now.AddDate(0, -2, 0)
		req := s.jsonReq(http.MethodPost, "/v1/events", map[string]any{
			"id":      "reject-evt-1",
			"type":    "reject_metric",
			"subject": "cust_reject",
			"time":    twoMonthsAgo.Format(time.RFC3339),
			"data":    map[string]any{"value": "1"},
		})
		var resp map[string]any
		status := s.do(req, &resp)
		assert.Equal(t, http.StatusBadRequest, status, "late event must be rejected when late_event_policy=reject")
	})

	// ── late_event_policy=quarantine ────────────────────────────────────────

	s.Run("late_event_quarantine_diverts_event", func() {
		var m metricResp
		s.post("/v1/metrics", map[string]any{
			"key": "quarantine_metric", "display_name": "Quarantine Metric",
			"aggregation_type": "sum", "value_type": "decimal",
			"late_event_policy": "quarantine",
		}, &m)

		twoMonthsAgo := now.AddDate(0, -2, 0)
		req := s.jsonReq(http.MethodPost, "/v1/events", map[string]any{
			"id":      "quarantine-evt-1",
			"type":    "quarantine_metric",
			"subject": "cust_quarantine",
			"time":    twoMonthsAgo.Format(time.RFC3339),
			"data":    map[string]any{"value": "1"},
		})
		var resp map[string]any
		status := s.do(req, &resp)
		require.Equal(t, http.StatusAccepted, status)
		assert.Equal(t, "quarantined", resp["status"])

		// Never reaches the events table or usage_aggregates.
		time.Sleep(300 * time.Millisecond) // let the worker have a chance, if it wrongly enqueued
		var eventCount int
		require.NoError(t, s.db.QueryRow(s.ctx,
			`SELECT COUNT(*) FROM events WHERE subject = $1`, "cust_quarantine",
		).Scan(&eventCount))
		assert.Equal(t, 0, eventCount, "quarantined event must not land in the events table")

		var quarantinedCount int
		require.NoError(t, s.db.QueryRow(s.ctx,
			`SELECT COUNT(*) FROM quarantined_events WHERE subject = $1 AND id = $2`,
			"cust_quarantine", "quarantine-evt-1",
		).Scan(&quarantinedCount))
		assert.Equal(t, 1, quarantinedCount, "quarantined event must be persisted in quarantined_events")
	})

	// ── late_event_policy=route_to_next_period ─────────────────────────────

	s.Run("late_event_route_to_next_period_aggregates_into_current_period", func() {
		var m metricResp
		s.post("/v1/metrics", map[string]any{
			"key": "route_metric", "display_name": "Route Metric",
			"aggregation_type": "sum", "value_type": "decimal",
			"late_event_policy": "route_to_next_period",
		}, &m)

		twoMonthsAgo := now.AddDate(0, -2, 0)
		customerID := "cust_route"
		req := s.jsonReq(http.MethodPost, "/v1/events", map[string]any{
			"id":      "route-evt-1",
			"type":    "route_metric",
			"subject": customerID,
			"time":    twoMonthsAgo.Format(time.RFC3339),
			"data":    map[string]any{"value": "1"},
		})
		var resp map[string]any
		status := s.do(req, &resp)
		require.Equal(t, http.StatusAccepted, status)
		assert.Equal(t, "accepted", resp["status"])

		s.waitForEvents(customerID, 1)

		// The raw event's stored time must be untouched (still 2 months ago).
		var storedTime time.Time
		require.NoError(t, s.db.QueryRow(s.ctx,
			`SELECT event_time FROM events WHERE subject = $1 AND id = $2`, customerID, "route-evt-1",
		).Scan(&storedTime))
		assert.WithinDuration(t, twoMonthsAgo, storedTime, time.Minute,
			"event_time must reflect when the event actually happened, not the aggregation period override")

		// But it must aggregate into the CURRENT period, not its own (past) one.
		currentPeriodStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
		pastPeriodStart := time.Date(twoMonthsAgo.Year(), twoMonthsAgo.Month(), 1, 0, 0, 0, 0, time.UTC)

		deadline := time.Now().Add(10 * time.Second)
		var currentPeriodCount int64
		for time.Now().Before(deadline) {
			_ = s.db.QueryRow(s.ctx,
				`SELECT COALESCE(event_count,0) FROM usage_aggregates WHERE customer_id=$1 AND metric_key=$2 AND period_start=$3`,
				customerID, "route_metric", currentPeriodStart,
			).Scan(&currentPeriodCount)
			if currentPeriodCount > 0 {
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		assert.Equal(t, int64(1), currentPeriodCount, "route_to_next_period must aggregate into the current period")

		var pastPeriodCount int64
		_ = s.db.QueryRow(s.ctx,
			`SELECT COALESCE(event_count,0) FROM usage_aggregates WHERE customer_id=$1 AND metric_key=$2 AND period_start=$3`,
			customerID, "route_metric", pastPeriodStart,
		).Scan(&pastPeriodCount)
		assert.Equal(t, int64(0), pastPeriodCount, "the event's own (past) period must not receive an aggregate row")
	})

	// ── late_event_policy=accept_into_open_period (default) ────────────────

	s.Run("late_event_accept_into_open_period_uses_own_period", func() {
		var m metricResp
		s.post("/v1/metrics", map[string]any{
			"key": "accept_metric", "display_name": "Accept Metric",
			"aggregation_type": "sum", "value_type": "decimal",
			// late_event_policy omitted — exercises the default.
		}, &m)

		twoMonthsAgo := now.AddDate(0, -2, 0)
		customerID := "cust_accept"
		req := s.jsonReq(http.MethodPost, "/v1/events", map[string]any{
			"id":      "accept-evt-1",
			"type":    "accept_metric",
			"subject": customerID,
			"time":    twoMonthsAgo.Format(time.RFC3339),
			"data":    map[string]any{"value": "1"},
		})
		var resp map[string]any
		status := s.do(req, &resp)
		require.Equal(t, http.StatusAccepted, status)
		s.waitForEvents(customerID, 1)

		pastPeriodStart := time.Date(twoMonthsAgo.Year(), twoMonthsAgo.Month(), 1, 0, 0, 0, 0, time.UTC)
		deadline := time.Now().Add(10 * time.Second)
		var pastPeriodCount int64
		for time.Now().Before(deadline) {
			_ = s.db.QueryRow(s.ctx,
				`SELECT COALESCE(event_count,0) FROM usage_aggregates WHERE customer_id=$1 AND metric_key=$2 AND period_start=$3`,
				customerID, "accept_metric", pastPeriodStart,
			).Scan(&pastPeriodCount)
			if pastPeriodCount > 0 {
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		assert.Equal(t, int64(1), pastPeriodCount, "accept_into_open_period must aggregate into the event's own (reopened) period")
	})

	// ── out-of-order arrival within a period must not change the aggregate ──

	s.Run("out_of_order_arrival_does_not_change_aggregate", func() {
		var m metricResp
		s.post("/v1/metrics", map[string]any{
			"key": "reorder_metric", "display_name": "Reorder Metric",
			"aggregation_type": "sum", "value_type": "decimal",
		}, &m)

		periodStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
		customerID := "cust_reorder"

		// Ingest 5 events with strictly decreasing timestamps (reverse order).
		var batch []map[string]any
		for i := 0; i < 5; i++ {
			batch = append(batch, map[string]any{
				"id":      fmt.Sprintf("reorder-evt-%d", i),
				"type":    "reorder_metric",
				"subject": customerID,
				"time":    periodStart.AddDate(0, 0, 4-i).Format(time.RFC3339), // 4,3,2,1,0
				"data":    map[string]any{"value": "1"},
			})
		}
		var resp map[string]any
		s.postMulti("/v1/events/batch", map[string]any{"events": batch}, &resp)
		s.waitForEvents(customerID, 5)

		var result struct {
			Value      string `json:"value"`
			EventCount int64  `json:"event_count"`
		}
		s.postOK("/v1/usage/compute", map[string]any{
			"customer_id":     customerID,
			"metric_key":      "reorder_metric",
			"period_start":    periodStart.Format(time.RFC3339),
			"period_end":      periodStart.AddDate(0, 1, 0).Format(time.RFC3339),
			"idempotency_key": "reorder-compute-1",
		}, &result)
		assert.Equal(t, "5", result.Value, "sum must be order-independent regardless of arrival order")
		assert.Equal(t, int64(5), result.EventCount)
	})
}

// TestUsageVerify covers POST /v1/usage/verify: no drift when
// usage_aggregates matches raw events, and correctly quantified drift after
// the materialised aggregate is corrupted.
func (s *E2ESuite) TestUsageVerify() {
	t := s.T()
	now := time.Now().UTC()
	periodStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	periodEnd := periodStart.AddDate(0, 1, 0)
	customerID := "cust_verify"

	type metricResp struct {
		Key string `json:"key"`
	}
	var m metricResp
	s.post("/v1/metrics", map[string]any{
		"key": "verify_metric", "display_name": "Verify Metric",
		"aggregation_type": "sum", "value_type": "decimal",
	}, &m)

	var batch []map[string]any
	for i := 0; i < 7; i++ {
		batch = append(batch, map[string]any{
			"id":      fmt.Sprintf("verify-evt-%d", i),
			"type":    "verify_metric",
			"subject": customerID,
			"time":    periodStart.Add(time.Duration(i) * time.Minute).Format(time.RFC3339),
			"data":    map[string]any{"value": "1"},
		})
	}
	var batchResp map[string]any
	s.postMulti("/v1/events/batch", map[string]any{"events": batch}, &batchResp)
	s.waitForEvents(customerID, 7)

	type driftItem struct {
		CustomerID        string `json:"customer_id"`
		MetricKey         string `json:"metric_key"`
		MaterializedValue string `json:"materialized_value"`
		RecomputedValue   string `json:"recomputed_value"`
		Drift             string `json:"drift"`
	}
	type verifyResult struct {
		CheckedCount int         `json:"checked_count"`
		DriftedCount int         `json:"drifted_count"`
		TotalDrift   string      `json:"total_drift"`
		Drifted      []driftItem `json:"drifted"`
	}

	verify := func() verifyResult {
		var result verifyResult
		s.postOK("/v1/usage/verify", map[string]any{
			"customer_id":  customerID,
			"metric_key":   "verify_metric",
			"period_start": periodStart.Format(time.RFC3339),
			"period_end":   periodEnd.Format(time.RFC3339),
		}, &result)
		return result
	}

	s.Run("no_drift_before_corruption", func() {
		result := verify()
		require.GreaterOrEqual(t, result.CheckedCount, 1)
		assert.Equal(t, 0, result.DriftedCount, "materialised aggregate must match raw events before any corruption")
		assert.Equal(t, "0", result.TotalDrift)
	})

	s.Run("drift_detected_after_corruption", func() {
		// Directly corrupt the materialised aggregate — simulates the exact
		// class of bug the verify endpoint exists to catch.
		_, err := s.db.Exec(s.ctx,
			`UPDATE usage_aggregates SET agg_value = agg_value + 100 WHERE customer_id = $1 AND metric_key = $2 AND period_start = $3`,
			customerID, "verify_metric", periodStart,
		)
		require.NoError(t, err)

		result := verify()
		require.Equal(t, 1, result.DriftedCount, "corrupted aggregate must be flagged as drifted")
		require.Len(t, result.Drifted, 1)
		assert.Equal(t, "verify_metric", result.Drifted[0].MetricKey)
		assert.Equal(t, "-100", result.Drifted[0].Drift, "drift must be recomputed minus materialised (7 - 107 = -100)")
		assert.Equal(t, "100", result.TotalDrift, "total_drift is reported as an absolute value")
	})
}
