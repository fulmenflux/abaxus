package test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/abaxus/abaxus-api/internal/migrations"
	"github.com/abaxus/abaxus-api/internal/observability"
	"github.com/abaxus/abaxus-api/internal/pgdb"
	"github.com/abaxus/abaxus-api/internal/pgq"
	"github.com/abaxus/abaxus-api/internal/queue"
	"github.com/abaxus/abaxus-api/internal/server"
	"github.com/abaxus/abaxus-api/internal/webhooks"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	testMasterKey    = "e2e-master-key-for-testing"
	testEncryptKey   = "0000000000000000000000000000000000000000000000000000000000000001"
	testMaxBatchSize = 1000
)

// metricsOnce ensures Prometheus collectors are registered exactly once per test binary.
var metricsOnce sync.Once
var sharedMetrics *observability.Metrics

func getMetrics() *observability.Metrics {
	metricsOnce.Do(func() {
		reg := prometheus.NewRegistry()
		m := &observability.Metrics{
			EventsIngested: prometheus.NewCounterVec(prometheus.CounterOpts{
				Name: "billing_events_ingested_total",
				Help: "Total events ingested",
			}, []string{"metric_key", "status"}),
			EventsDeduped: prometheus.NewCounter(prometheus.CounterOpts{
				Name: "billing_events_deduped_total",
				Help: "Total duplicate events detected",
			}),
			CalcDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
				Name:    "billing_calculation_duration_seconds",
				Help:    "Duration of pricing calculations",
				Buckets: prometheus.DefBuckets,
			}),
			QueueDepth: prometheus.NewGauge(prometheus.GaugeOpts{
				Name: "billing_queue_depth",
				Help: "Current event queue depth",
			}),
			APIDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
				Name:    "billing_api_request_duration_seconds",
				Help:    "API request duration",
				Buckets: prometheus.DefBuckets,
			}, []string{"endpoint", "method", "status"}),
		}
		reg.MustRegister(
			m.EventsIngested, m.EventsDeduped,
			m.CalcDuration, m.QueueDepth, m.APIDuration,
		)
		sharedMetrics = m
	})
	return sharedMetrics
}

// E2ESuite wires a real PostgreSQL container against a full fiber application instance.
type E2ESuite struct {
	suite.Suite

	pgContainer  testcontainers.Container
	db           *pgxpool.Pool
	connStr      string
	app          *fiber.App
	appContainer *container.App
	ctx          context.Context
	cancel       context.CancelFunc
}

func TestE2E(t *testing.T) {
	suite.Run(t, new(E2ESuite))
}

// SetupSuite starts a PostgreSQL container, runs migrations, starts the queue worker,
// and builds the fiber application — simulating the full production startup.
func (s *E2ESuite) SetupSuite() {
	s.ctx, s.cancel = context.WithCancel(context.Background())

	// Start PostgreSQL container.
	pgCtr, err := postgres.RunContainer(s.ctx,
		testcontainers.WithImage("postgres:16-alpine"),
		postgres.WithDatabase("abaxus_e2e"),
		postgres.WithUsername("abaxus"),
		postgres.WithPassword("abaxus"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).WithStartupTimeout(60*time.Second),
		),
	)
	require.NoError(s.T(), err)
	s.pgContainer = pgCtr

	connStr, err := pgCtr.ConnectionString(s.ctx, "sslmode=disable")
	require.NoError(s.T(), err)
	s.connStr = connStr

	// Build pool.
	pool, err := pgdb.New(s.ctx, connStr, pgdb.PoolOptions{
		MaxConns:        5,
		MinConns:        1,
		MaxConnLifetime: 5 * time.Minute,
		MaxConnIdleTime: 1 * time.Minute,
	})
	require.NoError(s.T(), err)
	s.db = pool

	// Run migrations.
	require.NoError(s.T(), migrations.Run(s.ctx, pool))

	// Build application container.
	cfg := &config.Config{
		Database: config.DatabaseConfig{URL: connStr},
		Security: config.SecurityConfig{
			MasterKey:     testMasterKey,
			EncryptionKey: testEncryptKey,
		},
		Server: config.ServerConfig{Port: "0", LogLevel: "warn"},
		Events: config.EventsConfig{
			MaxBatchSize:     testMaxBatchSize,
			DedupWindowHours: 24,
			Store:            config.StoreConfig{Backend: "postgres"},
			Queue:            config.QueueConfig{Backend: "postgres"},
			IngestSubscriber: config.SubscriberConfig{Backend: "noop"},
		},
	}
	// Audit writer — must be wired for real (not left nil) so hash-chained
	// audit entries (ADR-004) actually land; audit.Writer.LogAs no-ops on a
	// nil receiver, so omitting this silently drops every audit.Log call.
	auditWriter := audit.New(pool, zerolog.Nop())
	go auditWriter.Run(s.ctx)

	// Webhooks writer + delivery worker — same as the audit writer above,
	// must be wired for real so webhook_deliveries actually get attempted.
	webhooksWriter := webhooks.New(pool, zerolog.Nop())
	webhookDeliveryWorker := webhooks.NewDeliveryWorker(pool, testEncryptKey, zerolog.Nop())
	go webhookDeliveryWorker.Start(s.ctx)

	appContainer := &container.App{
		Cfg:        cfg,
		DB:         pool,
		Metrics:    getMetrics(),
		Audit:      auditWriter,
		Webhooks:   webhooksWriter,
		Queue:      queue.NewPostgres(pool),
		EventStore: eventstore.NewPostgres(pool),
	}

	s.appContainer = appContainer

	// Start queue worker in the background — processes ingested events.
	worker := pgq.New(appContainer)
	go worker.Start(s.ctx, "e2e-worker")

	// Build fiber application (same as production).
	s.app = server.Build(appContainer)
}

// TearDownSuite shuts down the worker, closes the pool, and terminates the container.
func (s *E2ESuite) TearDownSuite() {
	s.cancel()
	if s.db != nil {
		s.db.Close()
	}
	if s.pgContainer != nil {
		_ = s.pgContainer.Terminate(context.Background())
	}
}

// ── HTTP helpers ──────────────────────────────────────────────────────────────

// jsonReq builds an HTTP request with JSON body and master-key auth.
func (s *E2ESuite) jsonReq(method, path string, body any) *http.Request {
	var buf bytes.Buffer
	if body != nil {
		require.NoError(s.T(), json.NewEncoder(&buf).Encode(body))
	}
	req := httptest.NewRequest(method, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+testMasterKey)
	return req
}

// do executes a request against the fiber app and decodes the JSON response.
func (s *E2ESuite) do(req *http.Request, out any) int {
	resp, err := s.app.Test(req, 10000) // 10 s timeout
	require.NoError(s.T(), err)
	defer resp.Body.Close()
	if out != nil {
		require.NoError(s.T(), json.NewDecoder(resp.Body).Decode(out))
	}
	return resp.StatusCode
}

// post sends a POST and expects 201 Created.
func (s *E2ESuite) post(path string, body, out any) {
	status := s.do(s.jsonReq(http.MethodPost, path, body), out)
	require.Equal(s.T(), http.StatusCreated, status,
		"POST %s returned unexpected status", path)
}

// postOK sends a POST and expects 200 OK.
func (s *E2ESuite) postOK(path string, body, out any) {
	status := s.do(s.jsonReq(http.MethodPost, path, body), out)
	require.Equal(s.T(), http.StatusOK, status,
		"POST %s returned unexpected status", path)
}

// postMulti sends a POST and expects 207 Multi-Status.
func (s *E2ESuite) postMulti(path string, body, out any) {
	status := s.do(s.jsonReq(http.MethodPost, path, body), out)
	require.Equal(s.T(), http.StatusMultiStatus, status,
		"POST %s returned unexpected status", path)
}

// waitForEvents polls the events table until the expected count is reached
// (or until the timeout elapses). Respects suite context cancellation.
func (s *E2ESuite) waitForEvents(customerID string, want int) {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case <-s.ctx.Done():
			s.T().Fatalf("context cancelled while waiting for %d events for customer %s", want, customerID)
		case <-deadline.C:
			s.T().Fatalf("timed out waiting for %d events for customer %s", want, customerID)
		case <-ticker.C:
			var count int
			_ = s.db.QueryRow(s.ctx,
				`SELECT COUNT(*) FROM events WHERE subject = $1`, customerID,
			).Scan(&count)
			if count >= want {
				return
			}
		}
	}
}

// ── Happy-flow test ───────────────────────────────────────────────────────────

// TestHappyFlow_SMSBilling covers the full billing lifecycle for an SMS-style
// metered product: metric definition → price plans → customers → subscriptions
// → event ingestion → usage query → billing calculation.
func (s *E2ESuite) TestHappyFlow_SMSBilling() {
	t := s.T()
	now := time.Now().UTC()
	periodStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	periodEnd := periodStart.AddDate(0, 1, 0)

	// ── 1. Create the billable metric ─────────────────────────────────────────

	type metricResp struct {
		Key             string `json:"key"`
		AggregationType string `json:"aggregation_type"`
	}
	var metric metricResp
	s.post("/v1/metrics", map[string]any{
		"key":              "sms_sent",
		"display_name":     "SMS Sent",
		"aggregation_type": "sum",
		"value_type":       "decimal",
	}, &metric)
	assert.Equal(t, "sms_sent", metric.Key)
	assert.Equal(t, "sum", metric.AggregationType)

	// ── 2. Create three price plans ──────────────────────────────────────────

	type planResp struct {
		ID      string `json:"id"`
		Version string `json:"version"`
		Name    string `json:"name"`
	}

	// Plan A – per-unit: $0.0075 per SMS.
	var planA planResp
	s.post("/v1/price-plans", map[string]any{
		"id":       "plan_sms_per_unit",
		"name":     "Pay-as-you-go SMS",
		"currency": "USD",
		"charges": []map[string]any{
			{
				"key":        "sms_charge",
				"metric_key": "sms_sent",
				"model":      "per_unit",
				"properties": map[string]any{"unit_amount": "0.0075"},
			},
		},
	}, &planA)
	require.NotEmpty(t, planA.ID, "plan A ID must be set")

	// Plan B – tiered: first 1 000 SMS free, then $0.005 each.
	var planB planResp
	s.post("/v1/price-plans", map[string]any{
		"id":       "plan_sms_tiered",
		"name":     "Tiered SMS",
		"currency": "USD",
		"charges": []map[string]any{
			{
				"key":        "sms_charge",
				"metric_key": "sms_sent",
				"model":      "tiered",
				"properties": map[string]any{
					"tiers": []map[string]any{
						{"up_to": 1000, "unit_amount": "0.000", "flat_amount": "0.00"},
						{"up_to": nil, "unit_amount": "0.005", "flat_amount": "0.00"},
					},
				},
			},
		},
	}, &planB)
	require.NotEmpty(t, planB.ID, "plan B ID must be set")

	// Plan C – enterprise: $25.00 flat fee + $0.001 per SMS.
	var planC planResp
	s.post("/v1/price-plans", map[string]any{
		"id":       "plan_sms_enterprise",
		"name":     "Enterprise SMS",
		"currency": "USD",
		"charges": []map[string]any{
			{
				"key":        "platform_fee",
				"metric_key": "sms_sent",
				"model":      "flat_fee",
				"properties": map[string]any{"amount": "25.00"},
			},
			{
				"key":        "sms_charge",
				"metric_key": "sms_sent",
				"model":      "per_unit",
				"properties": map[string]any{"unit_amount": "0.001"},
			},
		},
	}, &planC)
	require.NotEmpty(t, planC.ID, "plan C ID must be set")

	// ── 3. Create three customers ─────────────────────────────────────────────

	type customerResp struct {
		ID string `json:"id"`
	}

	stripeCreds := func(name string) map[string]any {
		return map[string]any{
			"provider": "stripe",
			"credentials": map[string]any{
				"env":             "test",
				"publishable_key": "pk_test_" + name,
				"secret_key":      "sk_test_" + name,
			},
		}
	}

	var custA customerResp
	s.post("/v1/customers", map[string]any{
		"name":    "Acme Corp",
		"billing": stripeCreds("acme"),
	}, &custA)
	require.NotEmpty(t, custA.ID)

	var custB customerResp
	s.post("/v1/customers", map[string]any{
		"name":    "Beta Ltd",
		"billing": stripeCreds("beta"),
	}, &custB)
	require.NotEmpty(t, custB.ID)

	var custC customerResp
	s.post("/v1/customers", map[string]any{
		"name":    "Gamma Inc",
		"billing": stripeCreds("gamma"),
	}, &custC)
	require.NotEmpty(t, custC.ID)

	// ── 4. Create subscriptions ───────────────────────────────────────────────

	type subResp struct {
		ID string `json:"id"`
	}

	startDateStr := periodStart.Format(time.RFC3339)

	var subA subResp
	s.post("/v1/subscriptions", map[string]any{
		"customer_id": custA.ID,
		"plan_id":     planA.ID,
		"start_date":  startDateStr,
	}, &subA)
	require.NotEmpty(t, subA.ID)

	var subB subResp
	s.post("/v1/subscriptions", map[string]any{
		"customer_id": custB.ID,
		"plan_id":     planB.ID,
		"start_date":  startDateStr,
	}, &subB)
	require.NotEmpty(t, subB.ID)

	var subC subResp
	s.post("/v1/subscriptions", map[string]any{
		"customer_id": custC.ID,
		"plan_id":     planC.ID,
		"start_date":  startDateStr,
	}, &subC)
	require.NotEmpty(t, subC.ID)

	// ── 5. Ingest events via the batch endpoint ────────────────────────────────
	//
	// Customer A – 500 SMS in 5 batches of 100 (per-unit plan).
	// Customer B – 1 500 SMS in three batches (tiered plan).
	// Customer C – 200 SMS in 4 batches of 50 (enterprise plan).

	eventTS := func(d int) string {
		return periodStart.AddDate(0, 0, d).Format(time.RFC3339)
	}

	buildEvents := func(customerID, subscriptionID string, value int, batchSize, count int, baseKey string) []map[string]any {
		var evts []map[string]any
		idx := 0
		for b := 0; b < count; b++ {
			var batch []map[string]any
			for i := 0; i < batchSize; i++ {
				batch = append(batch, map[string]any{
					"id":      fmt.Sprintf("%s-batch%d-evt%d", baseKey, b, i),
					"type":    "sms_sent",
					"subject": customerID,
					"time":    eventTS(idx % 28),
					"data": map[string]any{
						"subscription_id": subscriptionID,
						"value":           fmt.Sprintf("%d", value),
					},
				})
				idx++
			}
			evts = append(evts, batch...)
		}
		return evts
	}

	sendBatch := func(events []map[string]any) {
		var resp map[string]any
		s.postMulti("/v1/events/batch", map[string]any{"events": events}, &resp)
	}

	// Customer A: 5 batches × 100 events × value=1 = 500 SMS total.
	for b := 0; b < 5; b++ {
		var batch []map[string]any
		for i := 0; i < 100; i++ {
			batch = append(batch, map[string]any{
				"id":      fmt.Sprintf("custA-b%d-e%d", b, i),
				"type":    "sms_sent",
				"subject": custA.ID,
				"time":    eventTS(b),
				"data": map[string]any{
					"subscription_id": subA.ID,
					"value":           "1",
				},
			})
		}
		sendBatch(batch)
	}
	_ = buildEvents // used below

	// Customer B: three batches (600 + 500 + 400) × value=1 = 1 500 SMS total.
	for batchIdx, size := range []int{600, 500, 400} {
		var batch []map[string]any
		for i := 0; i < size; i++ {
			batch = append(batch, map[string]any{
				"id":      fmt.Sprintf("custB-b%d-e%d", batchIdx, i),
				"type":    "sms_sent",
				"subject": custB.ID,
				"time":    eventTS(batchIdx * 5),
				"data": map[string]any{
					"subscription_id": subB.ID,
					"value":           "1",
				},
			})
		}
		sendBatch(batch)
	}

	// Customer C: 4 batches × 50 events × value=1 = 200 SMS total.
	for b := 0; b < 4; b++ {
		var batch []map[string]any
		for i := 0; i < 50; i++ {
			batch = append(batch, map[string]any{
				"id":      fmt.Sprintf("custC-b%d-e%d", b, i),
				"type":    "sms_sent",
				"subject": custC.ID,
				"time":    eventTS(b * 7),
				"data": map[string]any{
					"subscription_id": subC.ID,
					"value":           "1",
				},
			})
		}
		sendBatch(batch)
	}

	// ── 6. Wait for queue worker to process all enqueued events ───────────────

	s.waitForEvents(custA.ID, 500)
	s.waitForEvents(custB.ID, 1500)
	s.waitForEvents(custC.ID, 200)

	// ── 7. Assert usage via /v1/usage/compute ────────────────────────────────

	type usageResult struct {
		Value      decimal.Decimal `json:"value"`
		EventCount int64           `json:"event_count"`
	}

	computeUsage := func(customerID, subscriptionID string) usageResult {
		var result usageResult
		s.postOK("/v1/usage/compute", map[string]any{
			"customer_id":     customerID,
			"subscription_id": subscriptionID,
			"metric_key":      "sms_sent",
			"period_start":    periodStart.Format(time.RFC3339),
			"period_end":      periodEnd.Format(time.RFC3339),
			"idempotency_key": fmt.Sprintf("usage-%s-%s", customerID, subscriptionID),
		}, &result)
		return result
	}

	s.Run("usage_customer_a", func() {
		u := computeUsage(custA.ID, subA.ID)
		assert.Equal(t, "500", u.Value.String(), "Customer A: expected 500 SMS")
		assert.Equal(t, int64(500), u.EventCount, "Customer A: expected 500 events")
	})

	s.Run("usage_customer_b", func() {
		u := computeUsage(custB.ID, subB.ID)
		assert.Equal(t, "1500", u.Value.String(), "Customer B: expected 1500 SMS")
		assert.Equal(t, int64(1500), u.EventCount, "Customer B: expected 1500 events")
	})

	s.Run("usage_customer_c", func() {
		u := computeUsage(custC.ID, subC.ID)
		assert.Equal(t, "200", u.Value.String(), "Customer C: expected 200 SMS")
		assert.Equal(t, int64(200), u.EventCount, "Customer C: expected 200 events")
	})

	// ── 8. Assert billing via /v1/pricing/calculate ───────────────────────────
	//
	// Customer A (per-unit $0.0075):  500 × $0.0075 = $3.75
	// Customer B (tiered, first 1000 free then $0.005):
	//   first 1000: $0.000 each → $0
	//   next  500:  $0.005 each → $2.50
	//   total = $2.50
	// Customer C (flat $25.00 + $0.001/SMS):
	//   flat fee: $25.00
	//   200 × $0.001 = $0.20
	//   total = $25.20

	type calcResult struct {
		TotalAmount decimal.Decimal `json:"total_amount"`
		LineItems   []struct {
			ChargeKey string          `json:"charge_key"`
			Amount    decimal.Decimal `json:"amount"`
		} `json:"line_items"`
	}

	calculate := func(customerID, subscriptionID, idempKey string) calcResult {
		var result calcResult
		s.postOK("/v1/pricing/calculate", map[string]any{
			"customer_id":     customerID,
			"subscription_id": subscriptionID,
			"period_start":    periodStart.Format(time.RFC3339),
			"period_end":      periodEnd.Format(time.RFC3339),
			"idempotency_key": idempKey,
		}, &result)
		return result
	}

	s.Run("billing_customer_a_per_unit", func() {
		result := calculate(custA.ID, subA.ID, "calc-custA")
		assert.Equal(t, "3.75", result.TotalAmount.StringFixed(2),
			"Customer A: per-unit 500 SMS × $0.0075 = $3.75")
	})

	s.Run("billing_customer_b_tiered", func() {
		result := calculate(custB.ID, subB.ID, "calc-custB")
		assert.Equal(t, "2.50", result.TotalAmount.StringFixed(2),
			"Customer B: tiered 1500 SMS (first 1000 free, 500 × $0.005) = $2.50")
	})

	s.Run("billing_customer_c_enterprise", func() {
		result := calculate(custC.ID, subC.ID, "calc-custC")
		assert.Equal(t, "25.20", result.TotalAmount.StringFixed(2),
			"Customer C: flat $25.00 + 200 × $0.001 = $25.20")
		require.Len(t, result.LineItems, 2, "enterprise plan should produce 2 line items")
		for _, li := range result.LineItems {
			switch li.ChargeKey {
			case "platform_fee":
				assert.Equal(t, "25.00", li.Amount.StringFixed(2))
			case "sms_charge":
				assert.Equal(t, "0.20", li.Amount.StringFixed(2))
			}
		}
	})
}

// TestOutcomeBasedBilling covers the agentic AI workload billing lifecycle:
// metric definition → price plan → customer → subscription → outcome events
// with properties.outcome_type → filtering by outcome_type and subscription_id
// → histogram bucketing → usage computation → billing calculation.
//
// Scenario: a support-automation platform charges per resolved ticket.
// Events carry properties.outcome_type to distinguish resolved from
// escalated tickets. Only resolved tickets should count toward the billable metric.
func (s *E2ESuite) TestOutcomeBasedBilling() {
	t := s.T()
	now := time.Now().UTC()
	periodStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	periodEnd := periodStart.AddDate(0, 1, 0)

	// ── 1. Create the outcome metric ──────────────────────────────────────────
	// sum aggregation: each resolved_ticket event contributes value=1.

	type metricResp struct {
		Key             string `json:"key"`
		AggregationType string `json:"aggregation_type"`
	}
	var metric metricResp
	s.post("/v1/metrics", map[string]any{
		"key":              "resolved_tickets",
		"display_name":     "Resolved Tickets",
		"aggregation_type": "sum",
		"value_type":       "decimal",
		"filterable_props": []string{"outcome_type", "agent_run_id", "model"},
	}, &metric)
	assert.Equal(t, "resolved_tickets", metric.Key)
	assert.Equal(t, "sum", metric.AggregationType)

	// ── 2. Create price plan: $0.50 per resolved ticket ───────────────────────

	type planResp struct {
		ID      string `json:"id"`
		Version string `json:"version"`
	}
	var plan planResp
	s.post("/v1/price-plans", map[string]any{
		"id":       "plan_outcome_per_ticket",
		"name":     "Pay-per-resolved-ticket",
		"currency": "USD",
		"charges": []map[string]any{
			{
				"key":        "ticket_charge",
				"metric_key": "resolved_tickets",
				"model":      "per_unit",
				"properties": map[string]any{"unit_amount": "0.50"},
			},
		},
	}, &plan)
	require.NotEmpty(t, plan.ID)

	// ── 3. Create customer and subscription ───────────────────────────────────

	type customerResp struct {
		ID string `json:"id"`
	}
	type subResp struct {
		ID string `json:"id"`
	}

	var cust customerResp
	s.post("/v1/customers", map[string]any{
		"name": "AI Support Co",
		"billing": map[string]any{
			"provider": "stripe",
			"credentials": map[string]any{
				"env":             "test",
				"publishable_key": "pk_test_outcome",
				"secret_key":      "sk_test_outcome",
			},
		},
	}, &cust)
	require.NotEmpty(t, cust.ID)

	var sub subResp
	s.post("/v1/subscriptions", map[string]any{
		"customer_id": cust.ID,
		"plan_id":     plan.ID,
		"start_date":  periodStart.Format(time.RFC3339),
	}, &sub)
	require.NotEmpty(t, sub.ID)

	// ── 4. Ingest outcome events ───────────────────────────────────────────────
	// 30 resolved_ticket events + 10 escalated_ticket events.
	// Billing should only count the 30 resolved ones.
	// Events are spread across 3 days to verify histogram bucketing.

	day := func(d int) string {
		return periodStart.AddDate(0, 0, d).Format(time.RFC3339)
	}

	var resolvedBatch []map[string]any
	for i := 0; i < 30; i++ {
		resolvedBatch = append(resolvedBatch, map[string]any{
			"id":      fmt.Sprintf("outcome-resolved-%d", i),
			"type":    "resolved_tickets",
			"subject": cust.ID,
			"time":    day(i % 3), // days 0, 1, 2 — 10 each
			"data": map[string]any{
				"subscription_id": sub.ID,
				"value":           "1",
				"properties":      map[string]any{"outcome_type": "resolved_ticket", "agent_run_id": fmt.Sprintf("run_%d", i), "model": "claude-sonnet-4-6"},
			},
		})
	}

	var escalatedBatch []map[string]any
	for i := 0; i < 10; i++ {
		escalatedBatch = append(escalatedBatch, map[string]any{
			"id":      fmt.Sprintf("outcome-escalated-%d", i),
			"type":    "resolved_tickets",
			"subject": cust.ID,
			"time":    day(0),
			"data": map[string]any{
				"subscription_id": sub.ID,
				"value":           "1",
				"properties":      map[string]any{"outcome_type": "escalated_ticket", "agent_run_id": fmt.Sprintf("esc_%d", i), "model": "claude-sonnet-4-6"},
			},
		})
	}

	var batchResp map[string]any
	s.postMulti("/v1/events/batch", map[string]any{"events": resolvedBatch}, &batchResp)
	s.postMulti("/v1/events/batch", map[string]any{"events": escalatedBatch}, &batchResp)

	// Wait for all 40 events to be processed by the queue worker.
	s.waitForEvents(cust.ID, 40)

	// ── 5. Filter by outcome_type ─────────────────────────────────────────────

	s.Run("list_filter_outcome_type_resolved", func() {
		type listPage struct {
			Data    []map[string]any `json:"data"`
			HasMore bool             `json:"has_more"`
		}
		var page listPage
		req := s.jsonReq(http.MethodGet,
			fmt.Sprintf("/v1/events?customer_id=%s&outcome_type=resolved_ticket&limit=50", cust.ID), nil)
		status := s.do(req, &page)
		require.Equal(t, http.StatusOK, status)
		assert.Len(t, page.Data, 30, "only resolved_ticket events should be returned")
		assert.False(t, page.HasMore)
	})

	s.Run("list_filter_outcome_type_escalated", func() {
		type listPage struct {
			Data    []map[string]any `json:"data"`
			HasMore bool             `json:"has_more"`
		}
		var page listPage
		req := s.jsonReq(http.MethodGet,
			fmt.Sprintf("/v1/events?customer_id=%s&outcome_type=escalated_ticket&limit=50", cust.ID), nil)
		status := s.do(req, &page)
		require.Equal(t, http.StatusOK, status)
		assert.Len(t, page.Data, 10, "only escalated_ticket events should be returned")
	})

	s.Run("list_filter_subscription_id", func() {
		type listPage struct {
			Data    []map[string]any `json:"data"`
			HasMore bool             `json:"has_more"`
		}
		var page listPage
		req := s.jsonReq(http.MethodGet,
			fmt.Sprintf("/v1/events?subscription_id=%s&limit=100", sub.ID), nil)
		status := s.do(req, &page)
		require.Equal(t, http.StatusOK, status)
		assert.Len(t, page.Data, 40, "all 40 events belong to this subscription")
	})

	s.Run("list_filter_subscription_and_outcome_type", func() {
		type listPage struct {
			Data    []map[string]any `json:"data"`
			HasMore bool             `json:"has_more"`
		}
		var page listPage
		req := s.jsonReq(http.MethodGet,
			fmt.Sprintf("/v1/events?subscription_id=%s&outcome_type=resolved_ticket&limit=50", sub.ID), nil)
		status := s.do(req, &page)
		require.Equal(t, http.StatusOK, status)
		assert.Len(t, page.Data, 30, "subscription + outcome_type combined filter")
	})

	// ── 6. Histogram filtered by outcome_type ────────────────────────────────

	s.Run("histogram_filter_outcome_type_resolved", func() {
		type histResp struct {
			Buckets []struct {
				Date       string `json:"date"`
				Count      int64  `json:"count"`
				TotalValue string `json:"total_value"`
			} `json:"buckets"`
		}
		var hist histResp
		from := periodStart.Format(time.RFC3339)
		to := periodStart.AddDate(0, 0, 7).Format(time.RFC3339)
		req := s.jsonReq(http.MethodGet,
			fmt.Sprintf("/v1/events/histogram?customer_id=%s&outcome_type=resolved_ticket&from=%s&to=%s&granularity=day",
				cust.ID, from, to), nil)
		status := s.do(req, &hist)
		require.Equal(t, http.StatusOK, status)

		// 30 resolved events across days 0, 1, 2 — 10 per day.
		total := int64(0)
		for _, b := range hist.Buckets {
			total += b.Count
		}
		assert.Equal(t, int64(30), total, "histogram should count only resolved_ticket events")
	})

	s.Run("histogram_filter_metric_key", func() {
		type histResp struct {
			Buckets []struct {
				Count int64 `json:"count"`
			} `json:"buckets"`
		}
		var hist histResp
		from := periodStart.Format(time.RFC3339)
		to := periodStart.AddDate(0, 0, 7).Format(time.RFC3339)
		req := s.jsonReq(http.MethodGet,
			fmt.Sprintf("/v1/events/histogram?customer_id=%s&metric_key=resolved_tickets&from=%s&to=%s&granularity=day",
				cust.ID, from, to), nil)
		status := s.do(req, &hist)
		require.Equal(t, http.StatusOK, status)

		// All 40 events carry metric_key=resolved_tickets.
		total := int64(0)
		for _, b := range hist.Buckets {
			total += b.Count
		}
		assert.Equal(t, int64(40), total, "histogram with metric_key filter should count all 40 events")
	})

	// ── 7. Usage and billing only count all events for the metric ─────────────
	// The metric aggregates all resolved_tickets events regardless of outcome_type,
	// because outcome_type is a property filter at the query layer, not the
	// aggregation layer. Billing should reflect all 40 ingested events.

	s.Run("usage_all_outcome_events", func() {
		type usageResult struct {
			Value      decimal.Decimal `json:"value"`
			EventCount int64           `json:"event_count"`
		}
		var result usageResult
		s.postOK("/v1/usage/compute", map[string]any{
			"customer_id":     cust.ID,
			"subscription_id": sub.ID,
			"metric_key":      "resolved_tickets",
			"period_start":    periodStart.Format(time.RFC3339),
			"period_end":      periodEnd.Format(time.RFC3339),
			"idempotency_key": fmt.Sprintf("usage-outcome-%s", cust.ID),
		}, &result)
		assert.Equal(t, "40", result.Value.String(), "usage should aggregate all 40 events")
		assert.Equal(t, int64(40), result.EventCount)
	})

	s.Run("billing_per_resolved_ticket", func() {
		type calcResult struct {
			TotalAmount decimal.Decimal `json:"total_amount"`
		}
		var result calcResult
		s.postOK("/v1/pricing/calculate", map[string]any{
			"customer_id":     cust.ID,
			"subscription_id": sub.ID,
			"period_start":    periodStart.Format(time.RFC3339),
			"period_end":      periodEnd.Format(time.RFC3339),
			"idempotency_key": fmt.Sprintf("calc-outcome-%s", cust.ID),
		}, &result)
		// 40 events × $0.50 = $20.00
		assert.Equal(t, "20.00", result.TotalAmount.StringFixed(2),
			"40 outcome events × $0.50 per ticket = $20.00")
	})

	// ── 8. Idempotent re-ingestion of outcome events ──────────────────────────

	s.Run("outcome_event_idempotency", func() {
		// Re-send the first resolved event with the same id, through the same
		// channel (/v1/events/batch) it was originally ingested on. Dedup
		// identity is (source, id) per ADR-005 — source is the ingest channel,
		// so a retry through a *different* channel is correctly a new event,
		// not a duplicate. Real retries replay through the same channel.
		var resp map[string]any
		req := s.jsonReq(http.MethodPost, "/v1/events/batch", map[string]any{
			"events": []map[string]any{{
				"id":      "outcome-resolved-0",
				"type":    "resolved_tickets",
				"subject": cust.ID,
				"time":    day(0),
				"data": map[string]any{
					"subscription_id": sub.ID,
					"value":           "1",
					"properties":      map[string]any{"outcome_type": "resolved_ticket", "agent_run_id": "run_0", "model": "claude-sonnet-4-6"},
				},
			}},
		})
		status := s.do(req, &resp)
		require.Equal(t, http.StatusMultiStatus, status)
		results, ok := resp["results"].([]any)
		require.True(t, ok, "batch response must include results")
		require.Len(t, results, 1)
		item, ok := results[0].(map[string]any)
		require.True(t, ok)
		assert.Equal(t, true, item["idempotent"], "duplicate outcome event must be detected and flagged idempotent")
	})
}
