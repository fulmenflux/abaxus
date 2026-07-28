package test

// e2e_webhooks_test.go — covers the webhooks domain (subscription CRUD,
// signed at-least-once delivery, retry/backoff) and the usage/ledger export
// sinks (Phase 5, ADR-007's concrete surface): POST /v1/usage/export with
// sink=webhook (delivered through the webhooks pipeline) and sink=postgres
// (COPY into an operator-supplied destination table).

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type capturedWebhookRequest struct {
	Body      []byte
	Signature string
	EventType string
}

// TestWebhooksDelivery covers the happy path: subscribe -> trigger via
// usage/export sink=webhook -> delivery worker claims and POSTs it ->
// signature verifies against the secret returned at subscription creation
// -> the deliveries endpoint reports it as delivered.
func (s *E2ESuite) TestWebhooksDelivery() {
	t := s.T()

	var mu sync.Mutex
	var received []capturedWebhookRequest
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		received = append(received, capturedWebhookRequest{
			Body:      body,
			Signature: r.Header.Get("X-Abaxus-Signature"),
			EventType: r.Header.Get("X-Abaxus-Event"),
		})
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer receiver.Close()

	type subResp struct {
		ID     string `json:"id"`
		Secret string `json:"secret"`
	}
	var sub subResp
	s.post("/v1/webhooks/subscriptions", map[string]any{
		"url":         receiver.URL,
		"event_types": []string{"usage.export.completed"},
	}, &sub)
	require.NotEmpty(t, sub.ID)
	require.NotEmpty(t, sub.Secret)

	now := time.Now().UTC()
	var exportResult map[string]any
	s.postOK("/v1/usage/export", map[string]any{
		"customer_id":  "cust_webhook_test",
		"metric_key":   "nonexistent_metric_for_webhook_test",
		"period_start": now.AddDate(0, -1, 0).Format(time.RFC3339),
		"period_end":   now.Format(time.RFC3339),
		"sink":         "webhook",
	}, &exportResult)
	assert.Equal(t, "webhook", exportResult["sink"])

	deadline := time.Now().Add(20 * time.Second)
	for {
		mu.Lock()
		n := len(received)
		mu.Unlock()
		if n > 0 {
			break
		}
		require.False(t, time.Now().After(deadline), "timed out waiting for webhook delivery")
		time.Sleep(200 * time.Millisecond)
	}

	mu.Lock()
	req := received[0]
	mu.Unlock()
	assert.Equal(t, "usage.export.completed", req.EventType)

	mac := hmac.New(sha256.New, []byte(sub.Secret))
	mac.Write(req.Body)
	expectedSig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	assert.Equal(t, expectedSig, req.Signature, "HMAC signature must verify against the secret returned at creation")

	var payload map[string]any
	require.NoError(t, json.Unmarshal(req.Body, &payload))
	assert.Equal(t, "cust_webhook_test", payload["customer_id"])

	type deliveriesResp struct {
		Data []struct {
			Status string `json:"status"`
		} `json:"data"`
	}
	var dResp deliveriesResp
	deadline = time.Now().Add(10 * time.Second)
	for {
		listReq := s.jsonReq(http.MethodGet, "/v1/webhooks/subscriptions/"+sub.ID+"/deliveries", nil)
		status := s.do(listReq, &dResp)
		require.Equal(t, http.StatusOK, status)
		if len(dResp.Data) > 0 && dResp.Data[0].Status == "delivered" {
			break
		}
		require.False(t, time.Now().After(deadline), "delivery never reached 'delivered' status, last seen: %+v", dResp.Data)
		time.Sleep(300 * time.Millisecond)
	}
}

// TestWebhooksFailedDeliveryStaysPendingForRetry covers a failing endpoint:
// the first attempt is recorded with an error and the delivery stays
// 'pending' (not 'dead_letter') since max_attempts defaults to 8.
func (s *E2ESuite) TestWebhooksFailedDeliveryStaysPendingForRetry() {
	t := s.T()

	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer receiver.Close()

	type subResp struct {
		ID     string `json:"id"`
		Secret string `json:"secret"`
	}
	var sub subResp
	s.post("/v1/webhooks/subscriptions", map[string]any{
		"url":         receiver.URL,
		"event_types": []string{"usage.export.completed"},
	}, &sub)

	now := time.Now().UTC()
	var exportResult map[string]any
	s.postOK("/v1/usage/export", map[string]any{
		"customer_id":  "cust_webhook_fail_test",
		"metric_key":   "nonexistent_metric_for_webhook_fail_test",
		"period_start": now.AddDate(0, -1, 0).Format(time.RFC3339),
		"period_end":   now.Format(time.RFC3339),
		"sink":         "webhook",
	}, &exportResult)

	type deliveriesResp struct {
		Data []struct {
			Status       string `json:"status"`
			AttemptCount int    `json:"attempt_count"`
			LastError    string `json:"last_error"`
		} `json:"data"`
	}
	var dResp deliveriesResp
	deadline := time.Now().Add(15 * time.Second)
	for {
		listReq := s.jsonReq(http.MethodGet, "/v1/webhooks/subscriptions/"+sub.ID+"/deliveries", nil)
		status := s.do(listReq, &dResp)
		require.Equal(t, http.StatusOK, status)
		if len(dResp.Data) > 0 && dResp.Data[0].AttemptCount > 0 {
			break
		}
		require.False(t, time.Now().After(deadline), "first delivery attempt never recorded: %+v", dResp.Data)
		time.Sleep(300 * time.Millisecond)
	}
	assert.Equal(t, "pending", dResp.Data[0].Status,
		"a single failure with max_attempts=8 must stay pending for retry, not move to dead_letter")
	assert.NotEmpty(t, dResp.Data[0].LastError)
}

// TestUsageExportPostgresSink covers the "postgres" sink: computed
// usage_aggregates rows are COPY'd into an operator-supplied destination
// table. Uses the suite's own Postgres container as the destination — the
// sink is DSN-agnostic, any reachable Postgres works.
func (s *E2ESuite) TestUsageExportPostgresSink() {
	t := s.T()

	_, err := s.db.Exec(s.ctx, `CREATE TABLE IF NOT EXISTS usage_export_dest (
		customer_id TEXT, metric_key TEXT, period_start TIMESTAMPTZ, period_end TIMESTAMPTZ,
		agg_value DECIMAL(20,10), event_count BIGINT
	)`)
	require.NoError(t, err)

	type metricResp struct {
		Key string `json:"key"`
	}
	var m metricResp
	s.post("/v1/metrics", map[string]any{
		"key": "export_pg_metric", "display_name": "Export PG Metric",
		"aggregation_type": "sum", "value_type": "decimal",
	}, &m)

	now := time.Now().UTC()
	custID := "cust_export_pg"
	req := s.jsonReq(http.MethodPost, "/v1/events", map[string]any{
		"id": "export-pg-evt-1", "type": "export_pg_metric", "subject": custID,
		"time": now.Format(time.RFC3339), "data": map[string]any{"value": "5"},
	})
	var ingestResp map[string]any
	status := s.do(req, &ingestResp)
	require.Equal(t, http.StatusAccepted, status)
	s.waitForEvents(custID, 1)

	periodStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)

	// waitForEvents only confirms the events row landed; usage_aggregates is
	// upserted by the same worker goroutine right after, but poll for it
	// explicitly rather than assume ordering.
	deadline := time.Now().Add(10 * time.Second)
	for {
		var n int
		_ = s.db.QueryRow(s.ctx,
			`SELECT COUNT(*) FROM usage_aggregates WHERE customer_id = $1 AND metric_key = $2`,
			custID, "export_pg_metric").Scan(&n)
		if n > 0 {
			break
		}
		require.False(t, time.Now().After(deadline), "usage_aggregates row never materialised for %s", custID)
		time.Sleep(200 * time.Millisecond)
	}
	var exportResult map[string]any
	s.postOK("/v1/usage/export", map[string]any{
		"customer_id":  custID,
		"metric_key":   "export_pg_metric",
		"period_start": periodStart.Format(time.RFC3339),
		"period_end":   periodStart.AddDate(0, 1, 0).Format(time.RFC3339),
		"sink":         "postgres",
		"destination":  map[string]any{"dsn": s.connStr, "table": "usage_export_dest"},
	}, &exportResult)
	assert.Equal(t, "postgres", exportResult["sink"])
	assert.Equal(t, float64(1), exportResult["row_count"])

	var count int
	require.NoError(t, s.db.QueryRow(s.ctx,
		`SELECT COUNT(*) FROM usage_export_dest WHERE customer_id = $1`, custID).Scan(&count))
	assert.Equal(t, 1, count)
}
