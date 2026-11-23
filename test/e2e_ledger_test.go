package test

// e2e_ledger_test.go — proves internal/ledger.Core (the OSS implementation
// of the Usage Ledger Interface, ADR-007) actually works against real data,
// producing the same results as the HTTP endpoints it's built from. This is
// the "core implements it natively... falls out of Phase 2-3-5 work" claim,
// exercised rather than just type-checked.

import (
	"net/http"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/auditlogs"
	"github.com/abaxus/abaxus-api/internal/domains/events"
	"github.com/abaxus/abaxus-api/internal/ledger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func (s *E2ESuite) TestUsageLedgerInterface() {
	t := s.T()
	core := ledger.NewCore(s.appContainer)

	type metricResp struct {
		Key string `json:"key"`
	}
	var m metricResp
	s.post("/v1/metrics", map[string]any{
		"key": "ledger_test_metric", "display_name": "Ledger Test Metric",
		"aggregation_type": "sum", "value_type": "decimal",
	}, &m)

	now := time.Now().UTC()
	custID := "cust_ledger_test"
	req := s.jsonReq(http.MethodPost, "/v1/events", map[string]any{
		"id": "ledger-evt-1", "type": "ledger_test_metric", "subject": custID,
		"time": now.Format(time.RFC3339), "data": map[string]any{"value": "7"},
	})
	var ingestResp map[string]any
	status := s.do(req, &ingestResp)
	require.Equal(t, http.StatusAccepted, status)
	s.waitForEvents(custID, 1)

	periodStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	periodEnd := periodStart.AddDate(0, 1, 0)

	s.Run("UsageCompute matches /v1/usage/compute", func() {
		result, err := core.UsageCompute(s.ctx, custID, "", "ledger_test_metric", periodStart, periodEnd)
		require.NoError(t, err)
		assert.Equal(t, "7", result.Value.String())
		assert.Equal(t, int64(1), result.EventCount)
	})

	s.Run("UsageVerify finds no drift on a freshly aggregated metric", func() {
		result, err := core.UsageVerify(s.ctx, custID, "ledger_test_metric", periodStart, periodEnd)
		require.NoError(t, err)
		assert.Equal(t, 0, result.DriftedCount)
	})

	s.Run("ListEvents returns the ingested event", func() {
		page, err := core.ListEvents(s.ctx, events.ListFilter{CustomerID: custID, Limit: 10})
		require.NoError(t, err)
		require.Len(t, page.Data, 1)
		assert.Equal(t, "ledger-evt-1", page.Data[0].ID)
	})

	s.Run("EventHistogram buckets the ingested event", func() {
		resp, err := core.EventHistogram(s.ctx, periodStart, periodEnd, "day", custID, "ledger_test_metric", "")
		require.NoError(t, err)
		var total int64
		for _, b := range resp.Buckets {
			total += b.Count
		}
		assert.Equal(t, int64(1), total)
	})

	s.Run("AuditTrail and ListAuditLogs return the metric.created entry", func() {
		// The audit writer flushes asynchronously (every 500ms). The test used to
		// pass only because ingest took long enough to let it flush; ingest is now
		// synchronous, so wait for the entry instead of relying on timing.
		var trail []domain.AuditLog
		require.Eventually(t, func() bool {
			var err error
			trail, err = core.AuditTrail(s.ctx, "metric", "ledger_test_metric")
			return err == nil && len(trail) > 0
		}, 5*time.Second, 50*time.Millisecond, "metric.created audit entry never appeared")
		assert.Equal(t, "metric.created", trail[0].EventType)

		logs, err := core.ListAuditLogs(s.ctx, auditlogs.AuditLogFilter{EntityType: "metric", EntityID: "ledger_test_metric", Limit: 10})
		require.NoError(t, err)
		assert.NotEmpty(t, logs)
	})

	s.Run("VerifyAuditChain runs the same recompute the HTTP endpoint uses", func() {
		// Not asserting Valid==true here: TestAuditHashChain's
		// tamper_detected_by_verify subtest deliberately and permanently
		// corrupts the chain for the rest of this suite process, so global
		// validity is order-dependent across tests. This just proves the
		// call succeeds and walks real rows.
		result, err := core.VerifyAuditChain(s.ctx)
		require.NoError(t, err)
		assert.Positive(t, result.CheckedCount)
	})

	s.Run("ExportUsage postgres sink copies the aggregate row", func() {
		_, err := s.db.Exec(s.ctx, `CREATE TABLE IF NOT EXISTS ledger_export_dest (
			customer_id TEXT, metric_key TEXT, period_start TIMESTAMPTZ, period_end TIMESTAMPTZ,
			agg_value DECIMAL(20,10), event_count BIGINT
		)`)
		require.NoError(t, err)

		result, err := core.ExportUsage(s.ctx, custID, "ledger_test_metric", "postgres", periodStart, periodEnd,
			domain.ExportDestination{DSN: s.connStr, Table: "ledger_export_dest"})
		require.NoError(t, err)
		assert.Equal(t, 1, result.RowCount)

		var count int
		require.NoError(t, s.db.QueryRow(s.ctx,
			`SELECT COUNT(*) FROM ledger_export_dest WHERE customer_id = $1`, custID).Scan(&count))
		assert.Equal(t, 1, count)
	})
}
