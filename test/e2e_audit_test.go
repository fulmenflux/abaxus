package test

// e2e_audit_test.go — covers ADR-004 (hash-chained audit ledger) and §11
// (export, per-entity trail) against the real HTTP + audit.Writer pipeline.

import (
	"fmt"
	"net/http"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// waitForAuditEntries polls audit_logs until at least want rows exist for
// the given entity, or times out. The audit.Writer flushes asynchronously
// (batched, 500ms ticker), so callers must wait rather than assert immediately.
func (s *E2ESuite) waitForAuditEntries(entityType, entityID string, want int) {
	deadline := time.Now().Add(10 * time.Second)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		var count int
		_ = s.db.QueryRow(s.ctx,
			`SELECT COUNT(*) FROM audit_logs WHERE entity_type = $1 AND entity_id = $2`,
			entityType, entityID,
		).Scan(&count)
		if count >= want {
			return
		}
		select {
		case <-s.ctx.Done():
			s.T().Fatalf("context cancelled waiting for %d audit entries (entity=%s/%s)", want, entityType, entityID)
		case <-ticker.C:
			if time.Now().After(deadline) {
				s.T().Fatalf("timed out waiting for %d audit entries (entity=%s/%s)", want, entityType, entityID)
			}
		}
	}
}

// TestAuditHashChain covers: the chain verifies clean after normal writes,
// the per-entity trail returns entries oldest-first, export returns matching
// entries, and verify correctly detects a tampered row.
func (s *E2ESuite) TestAuditHashChain() {
	t := s.T()

	type metricResp struct {
		Key string `json:"key"`
	}
	type verifyResp struct {
		CheckedCount int64  `json:"checked_count"`
		Valid        bool   `json:"valid"`
		BrokenAtSeq  *int64 `json:"broken_at_seq"`
		BrokenAtID   string `json:"broken_at_id"`
	}

	verify := func() verifyResp {
		var result verifyResp
		req := s.jsonReq(http.MethodGet, "/v1/audit-logs/verify", nil)
		status := s.do(req, &result)
		require.Equal(t, http.StatusOK, status)
		return result
	}

	s.Run("chain_valid_after_normal_writes", func() {
		metricKey := fmt.Sprintf("audit_metric_%d", time.Now().UnixNano())
		var m metricResp
		s.post("/v1/metrics", map[string]any{
			"key": metricKey, "display_name": "Audit Metric",
			"aggregation_type": "sum", "value_type": "decimal",
		}, &m)
		s.waitForAuditEntries("metric", metricKey, 1)

		result := verify()
		assert.True(t, result.Valid, "chain must be valid after only legitimate writes")
		assert.GreaterOrEqual(t, result.CheckedCount, int64(1))
		assert.Nil(t, result.BrokenAtSeq)
	})

	s.Run("trail_returns_entity_history_oldest_first", func() {
		metricKey := fmt.Sprintf("audit_trail_metric_%d", time.Now().UnixNano())
		var m metricResp
		s.post("/v1/metrics", map[string]any{
			"key": metricKey, "display_name": "Trail Metric",
			"aggregation_type": "sum", "value_type": "decimal",
		}, &m)
		s.waitForAuditEntries("metric", metricKey, 1)

		var patchResp map[string]string
		patchReq := s.jsonReq(http.MethodPatch, "/v1/metrics/"+metricKey, map[string]any{"display_name": "Updated Name"})
		status := s.do(patchReq, &patchResp)
		require.Equal(t, http.StatusOK, status)
		s.waitForAuditEntries("metric", metricKey, 2)

		type trailResp struct {
			Data []struct {
				Seq       int64  `json:"seq"`
				EventType string `json:"event_type"`
			} `json:"data"`
		}
		var trail trailResp
		req := s.jsonReq(http.MethodGet, "/v1/audit-logs/entities/metric/"+metricKey, nil)
		status = s.do(req, &trail)
		require.Equal(t, http.StatusOK, status)
		require.Len(t, trail.Data, 2, "trail must contain both the create and update entries")
		assert.Equal(t, "metric.created", trail.Data[0].EventType, "trail must be oldest-first")
		assert.Equal(t, "metric.updated", trail.Data[1].EventType)
		assert.Less(t, trail.Data[0].Seq, trail.Data[1].Seq, "seq must increase monotonically")
	})

	s.Run("export_returns_matching_entries", func() {
		metricKey := fmt.Sprintf("audit_export_metric_%d", time.Now().UnixNano())
		var m metricResp
		s.post("/v1/metrics", map[string]any{
			"key": metricKey, "display_name": "Export Metric",
			"aggregation_type": "sum", "value_type": "decimal",
		}, &m)
		s.waitForAuditEntries("metric", metricKey, 1)

		type exportResp struct {
			Data      []map[string]any `json:"data"`
			Count     int              `json:"count"`
			Truncated bool             `json:"truncated"`
		}
		var result exportResp
		req := s.jsonReq(http.MethodGet, "/v1/audit-logs/export?entity_type=metric&entity_id="+metricKey, nil)
		status := s.do(req, &result)
		require.Equal(t, http.StatusOK, status)
		require.Len(t, result.Data, 1)
		assert.Equal(t, "metric.created", result.Data[0]["event_type"])
		assert.False(t, result.Truncated)
	})

	s.Run("tamper_detected_by_verify", func() {
		// Establish a clean baseline entry, then directly corrupt its stored
		// hash — simulating exactly the class of tampering this endpoint
		// exists to catch. Run last: this permanently breaks the chain for
		// the remainder of the suite process, by design.
		metricKey := fmt.Sprintf("audit_tamper_metric_%d", time.Now().UnixNano())
		var m metricResp
		s.post("/v1/metrics", map[string]any{
			"key": metricKey, "display_name": "Tamper Metric",
			"aggregation_type": "sum", "value_type": "decimal",
		}, &m)
		s.waitForAuditEntries("metric", metricKey, 1)

		var id string
		require.NoError(t, s.db.QueryRow(s.ctx,
			`SELECT id FROM audit_logs WHERE entity_type = 'metric' AND entity_id = $1`, metricKey,
		).Scan(&id))

		_, err := s.db.Exec(s.ctx, `UPDATE audit_logs SET hash = 'tampered-hash' WHERE id = $1`, id)
		require.NoError(t, err)

		result := verify()
		assert.False(t, result.Valid, "verify must detect the tampered row")
		require.NotNil(t, result.BrokenAtSeq)
		assert.Equal(t, id, result.BrokenAtID)
	})
}
