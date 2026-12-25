package test

// Integration tests for the ingest guarantees documented in knowledge/03,
// section 5: an event is counted exactly once however it is retried, raced or
// replayed, and no failure can leave it stored but uncounted.
//
// Every test runs twice, against both ingest strategies:
//   - "direct": events are stored and counted inside the request (group commit)
//   - "queued": events are queued and counted by the worker
//   - "log": events go to a Redpanda log; the dedup stage and the sink count them

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/migrations"
	"github.com/abaxus/abaxus-api/internal/pgdb"
	"github.com/abaxus/abaxus-api/internal/pgq"
	"github.com/abaxus/abaxus-api/internal/queue"
	"github.com/abaxus/abaxus-api/internal/server"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

// ingestStack is one fully wired application on its own database.
type ingestStack struct {
	mode  string
	drop  string // events.file_drop_root of this stack
	app   *fiber.App
	capp  *container.App // the application the routes were built from
	db    *pgxpool.Pool
	store eventstore.EventStore
	seq   int
	mu    sync.Mutex
}

func (s *ingestStack) nextID(prefix string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	return fmt.Sprintf("%s-%s-%d", prefix, s.mode, s.seq)
}

func (s *ingestStack) post(t *testing.T, path string, body any) (int, map[string]any) {
	t.Helper()
	var buf bytes.Buffer
	require.NoError(t, json.NewEncoder(&buf).Encode(body))
	req := httptest.NewRequest(http.MethodPost, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+testMasterKey)
	resp, err := s.app.Test(req, 20000)
	require.NoError(t, err)
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func (s *ingestStack) count(t *testing.T, q string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, s.db.QueryRow(context.Background(), q, args...).Scan(&n))
	return n
}

// eventually polls cond until it is true or the timeout passes.
func eventually(t *testing.T, timeout time.Duration, msg string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out: %s", msg)
}

// events returns how many events are stored for a customer, and the aggregated
// count and value the materialised aggregates hold.
func (s *ingestStack) totals(t *testing.T, customer string) (events, aggCount int, aggValue decimal.Decimal) {
	t.Helper()
	events = s.count(t, `SELECT count(*) FROM events WHERE subject = $1`, customer)
	require.NoError(t, s.db.QueryRow(context.Background(),
		`SELECT COALESCE(sum(event_count),0), COALESCE(sum(agg_value),0) FROM usage_aggregates WHERE customer_id = $1`, customer,
	).Scan(&aggCount, &aggValue))
	return
}

func startIngestStacks(t *testing.T) map[string]*ingestStack {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	pg, err := postgres.Run(ctx, "postgres:16-alpine",
		postgres.WithDatabase("postgres"),
		postgres.WithUsername("abaxus"),
		postgres.WithPassword("abaxus"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).WithStartupTimeout(60*time.Second)),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pg.Terminate(context.Background()) })

	admin, err := pgdb.New(ctx, mustConn(t, ctx, pg, "postgres"), pgdb.PoolOptions{MaxConns: 2, MinConns: 1})
	require.NoError(t, err)
	t.Cleanup(admin.Close)

	stacks := map[string]*ingestStack{}
	var brokers string // started on first use: only the log stack needs it
	for _, mode := range []string{config.IngestModeDirect, config.IngestModeQueued, config.IngestModeLog} {
		dbName := "ingest_" + mode
		_, err := admin.Exec(ctx, "CREATE DATABASE "+dbName)
		require.NoError(t, err)

		pool, err := pgdb.New(ctx, mustConn(t, ctx, pg, dbName), pgdb.PoolOptions{MaxConns: 20, MinConns: 2})
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		require.NoError(t, migrations.Run(ctx, pool))

		store := eventstore.NewPostgres(pool)
		dropRoot := t.TempDir()
		cfg := &config.Config{
			Security: config.SecurityConfig{MasterKey: testMasterKey, EncryptionKey: testEncryptKey},
			Server:   config.ServerConfig{Port: "0", LogLevel: "warn"},
			Events: config.EventsConfig{
				MaxBatchSize:           testMaxBatchSize,
				IdempotencyHorizonDays: 400,
				IngestMode:             mode,
				IngestFlushers:         4,
				WorkerConcurrency:      4,
				WorkerBatchSize:        100,
				WorkerMaxAttempts:      2,
				Store:                  config.StoreConfig{Backend: "postgres"},
				Queue:                  config.QueueConfig{Backend: "postgres"},
				IngestSubscriber:       config.SubscriberConfig{Backend: "noop"},
				FileDropRoot:           dropRoot,
				EnforceHardCaps:        true,
			},
		}
		auditWriter := audit.New(pool, zerolog.Nop())
		go auditWriter.Run(ctx)
		app := &container.App{
			Cfg: cfg, DB: pool, Metrics: getMetrics(), Audit: auditWriter, Log: zerolog.Nop(),
			Queue: queue.NewPostgres(pool), EventStore: store,
		}
		if mode == config.IngestModeLog {
			if brokers == "" {
				brokers = startRedpanda(t, ctx)
			}
			startLogPipeline(t, ctx, app, pool, store, brokers)
		}
		worker := pgq.New(app)
		go worker.Start(ctx, "ingest-test-worker")

		stacks[mode] = &ingestStack{mode: mode, drop: dropRoot, app: server.Build(app), capp: app, db: pool, store: store}
	}
	return stacks
}

func mustConn(t *testing.T, ctx context.Context, pg *postgres.PostgresContainer, db string) string {
	t.Helper()
	host, err := pg.Host(ctx)
	require.NoError(t, err)
	port, err := pg.MappedPort(ctx, "5432/tcp")
	require.NoError(t, err)
	return fmt.Sprintf("postgres://abaxus:abaxus@%s:%s/%s?sslmode=disable", host, port.Port(), db)
}

// domainEvent is the stored form of an event, for tests that talk to the store
// directly instead of through HTTP.
type domainEvent = domain.Event

func newDomainEvent(id, subject string, value int64) domainEvent {
	now := time.Now().UTC()
	return domainEvent{
		Seq: idgen.NewULID(), ID: id, Source: domain.DefaultEventSource, SpecVersion: "1.0",
		Type: "it.requests", Subject: subject, Time: now, ReceivedAt: now, ProjectID: "proj_default",
		Data:        domain.EventData{Value: decimal.NewFromInt(value)},
		PayloadHash: fmt.Sprintf("%s-%d", id, value),
	}
}

func ev(id, subject string, value any) map[string]any {
	return map[string]any{"id": id, "type": "it.requests", "subject": subject, "data": map[string]any{"value": value}}
}

// TestIngestGuarantees runs every guarantee against both ingest strategies.
func TestIngestGuarantees(t *testing.T) {
	stacks := startIngestStacks(t)

	for mode, st := range stacks {
		t.Run(mode, func(t *testing.T) {
			t.Run("concurrent duplicates without a timestamp are counted once", func(t *testing.T) {
				customer, id := st.nextID("cust"), st.nextID("evt")
				const racers = 50
				var wg sync.WaitGroup
				for i := 0; i < racers; i++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						code, _ := st.post(t, "/v1/events", ev(id, customer, 1))
						assert.Equal(t, http.StatusAccepted, code)
					}()
				}
				wg.Wait()
				eventually(t, 20*time.Second, "event counted", func() bool {
					_, agg, _ := st.totals(t, customer)
					return agg >= 1
				})
				time.Sleep(500 * time.Millisecond) // let any straggler land
				events, agg, value := st.totals(t, customer)
				assert.Equal(t, 1, events, "stored once")
				assert.Equal(t, 1, agg, "counted once")
				assert.True(t, value.Equal(decimal.NewFromInt(1)), "value counted once, got %s", value)
			})

			t.Run("the same event through single, batch and backfill is one event", func(t *testing.T) {
				customer, id := st.nextID("cust"), st.nextID("evt")
				e := ev(id, customer, 1)
				code, _ := st.post(t, "/v1/events", e)
				require.Equal(t, http.StatusAccepted, code)
				code, _ = st.post(t, "/v1/events/batch", map[string]any{"events": []any{e}})
				require.Equal(t, http.StatusMultiStatus, code)
				code, _ = st.post(t, "/v1/events/backfill", map[string]any{"events": []any{e}})
				require.Equal(t, http.StatusMultiStatus, code)

				eventually(t, 20*time.Second, "event stored", func() bool {
					n, _, _ := st.totals(t, customer)
					return n >= 1
				})
				time.Sleep(300 * time.Millisecond)
				events, _, _ := st.totals(t, customer)
				assert.Equal(t, 1, events, "channel is not part of the event identity")
			})

			t.Run("a reused id with different content is a conflict and the original is kept", func(t *testing.T) {
				customer, id := st.nextID("cust"), st.nextID("evt")
				code, _ := st.post(t, "/v1/events", ev(id, customer, 5))
				require.Equal(t, http.StatusAccepted, code)
				eventually(t, 20*time.Second, "first event counted", func() bool {
					_, agg, _ := st.totals(t, customer)
					return agg == 1
				})

				code, body := st.post(t, "/v1/events", ev(id, customer, 99))
				assert.Equal(t, http.StatusConflict, code)
				errObj, _ := body["error"].(map[string]any)
				assert.Equal(t, "IDEMPOTENCY_CONFLICT", errObj["code"])

				// An identical resend is a harmless duplicate, not a conflict.
				code, body = st.post(t, "/v1/events", ev(id, customer, 5))
				assert.Equal(t, http.StatusAccepted, code)
				assert.Equal(t, true, body["idempotent"])

				_, agg, value := st.totals(t, customer)
				assert.Equal(t, 1, agg)
				assert.True(t, value.Equal(decimal.NewFromInt(5)), "original value kept, got %s", value)
				if mode != config.IngestModeDirect {
					// The conflict is recorded when the worker or the dedup stage sees the copy.
					eventually(t, 20*time.Second, "anomaly recorded", func() bool {
						return st.count(t, `SELECT count(*) FROM ingest_anomalies WHERE event_id = $1`, id) >= 1
					})
				} else {
					assert.Equal(t, 1, st.count(t, `SELECT count(*) FROM ingest_anomalies WHERE event_id = $1`, id))
				}
			})

			t.Run("key order in properties is not a conflict", func(t *testing.T) {
				customer, id := st.nextID("cust"), st.nextID("evt")
				a := ev(id, customer, 1)
				a["data"].(map[string]any)["properties"] = json.RawMessage(`{"model":"large","region":"eu"}`)
				b := ev(id, customer, 1)
				b["data"].(map[string]any)["properties"] = json.RawMessage(`{"region":"eu","model":"large"}`)
				code, _ := st.post(t, "/v1/events", a)
				require.Equal(t, http.StatusAccepted, code)
				eventually(t, 20*time.Second, "counted", func() bool { _, agg, _ := st.totals(t, customer); return agg == 1 })
				code, _ = st.post(t, "/v1/events", b)
				assert.Equal(t, http.StatusAccepted, code)
			})

			t.Run("keys survive far longer than the old 24 hour window", func(t *testing.T) {
				customer, id := st.nextID("cust"), st.nextID("evt")
				code, _ := st.post(t, "/v1/events", ev(id, customer, 1))
				require.Equal(t, http.StatusAccepted, code)
				eventually(t, 20*time.Second, "counted", func() bool { _, agg, _ := st.totals(t, customer); return agg == 1 })

				// Age the key to 30 days and run the purge the way the cleanup worker does.
				_, err := st.db.Exec(context.Background(),
					`UPDATE idempotency_keys SET created_at = now() - interval '30 days' WHERE event_id = $1`, id)
				require.NoError(t, err)
				_, err = st.store.DeleteExpiredIdempotencyKeys(context.Background(), time.Now().Add(-400*24*time.Hour))
				require.NoError(t, err)

				// A retry with a different timestamp is still recognised.
				retry := ev(id, customer, 1)
				retry["time"] = time.Now().UTC().Add(-time.Minute).Format(time.RFC3339)
				code, body := st.post(t, "/v1/events", retry)
				assert.Equal(t, http.StatusAccepted, code)
				time.Sleep(500 * time.Millisecond)
				_, agg, _ := st.totals(t, customer)
				assert.Equal(t, 1, agg, "counted once")
				_ = body
			})

			t.Run("events older than the idempotency horizon are quarantined", func(t *testing.T) {
				customer, id := st.nextID("cust"), st.nextID("evt")
				old := ev(id, customer, 1)
				old["time"] = time.Now().UTC().AddDate(-2, 0, 0).Format(time.RFC3339)
				code, body := st.post(t, "/v1/events", old)
				assert.Equal(t, http.StatusAccepted, code)
				assert.Equal(t, "quarantined", body["status"])
				events, _, _ := st.totals(t, customer)
				assert.Equal(t, 0, events)
				assert.Equal(t, 1, st.count(t, `SELECT count(*) FROM quarantined_events WHERE subject = $1`, customer))
			})

			t.Run("a batch reports per-event outcomes", func(t *testing.T) {
				customer := st.nextID("cust")
				idA, idB := st.nextID("evt"), st.nextID("evt")
				code, _ := st.post(t, "/v1/events", ev(idA, customer, 1))
				require.Equal(t, http.StatusAccepted, code)
				eventually(t, 20*time.Second, "counted", func() bool { _, agg, _ := st.totals(t, customer); return agg == 1 })

				code, body := st.post(t, "/v1/events/batch", map[string]any{"events": []any{
					ev(idA, customer, 1),                  // duplicate
					ev(idB, customer, 2),                  // new
					ev(idA, customer, 1234),               // conflict with the first
					map[string]any{"id": "", "type": "x"}, // invalid
				}})
				require.Equal(t, http.StatusMultiStatus, code)
				results, _ := body["results"].([]any)
				require.Len(t, results, 4)
				item := func(i int) map[string]any { m, _ := results[i].(map[string]any); return m }
				assert.Equal(t, true, item(0)["idempotent"])
				assert.EqualValues(t, http.StatusAccepted, item(1)["status"])
				assert.EqualValues(t, http.StatusConflict, item(2)["status"])
				assert.EqualValues(t, http.StatusBadRequest, item(3)["status"])
			})
		})
	}
}

// TestWriteBatchIsAtomic proves the property behind "no failure can leave an
// event stored but uncounted": the key, the event and the aggregate commit
// together or not at all.
func TestWriteBatchIsAtomic(t *testing.T) {
	st := startIngestStacks(t)[config.IngestModeDirect]
	ctx := context.Background()
	bw := st.store.(eventstore.BatchWriter)

	mk := func(id, subject string, value int64) domainEvent {
		return newDomainEvent(id, subject, value)
	}

	t.Run("rollback leaves nothing behind", func(t *testing.T) {
		tx, err := st.db.Begin(ctx)
		require.NoError(t, err)
		res, err := bw.WriteBatch(ctx, tx, []domainEvent{mk("atomic-1", "atomic-cust-1", 3)}, eventstore.WriteLive)
		require.NoError(t, err)
		require.Equal(t, 1, res.Inserted)
		require.NoError(t, tx.Rollback(ctx))

		assert.Equal(t, 0, st.count(t, `SELECT count(*) FROM events WHERE subject = 'atomic-cust-1'`))
		assert.Equal(t, 0, st.count(t, `SELECT count(*) FROM usage_aggregates WHERE customer_id = 'atomic-cust-1'`))
		assert.Equal(t, 0, st.count(t, `SELECT count(*) FROM idempotency_keys WHERE event_id = 'atomic-1'`),
			"a rolled-back event must not leave its key behind, or a retry would be rejected as a duplicate")
	})

	t.Run("a failing event fails the whole batch and nothing is stored", func(t *testing.T) {
		good := mk("atomic-2", "atomic-cust-2", 1)
		bad := mk("atomic-3", "atomic-cust-2", 1)
		bad.Data.Value = decimal.NewFromInt(10_000_000_000_000) // overflows DECIMAL(20,10)

		tx, err := st.db.Begin(ctx)
		require.NoError(t, err)
		_, err = bw.WriteBatch(ctx, tx, []domainEvent{good, bad}, eventstore.WriteLive)
		require.Error(t, err)
		_ = tx.Rollback(ctx)

		assert.Equal(t, 0, st.count(t, `SELECT count(*) FROM events WHERE subject = 'atomic-cust-2'`))
		assert.Equal(t, 0, st.count(t, `SELECT count(*) FROM idempotency_keys WHERE event_id IN ('atomic-2','atomic-3')`))
	})

	t.Run("duplicates inside one batch are counted once", func(t *testing.T) {
		tx, err := st.db.Begin(ctx)
		require.NoError(t, err)
		res, err := bw.WriteBatch(ctx, tx, []domainEvent{
			mk("atomic-4", "atomic-cust-4", 1), mk("atomic-4", "atomic-cust-4", 1), mk("atomic-4", "atomic-cust-4", 1),
		}, eventstore.WriteLive)
		require.NoError(t, err)
		require.NoError(t, tx.Commit(ctx))
		assert.Equal(t, 1, res.Inserted)
		assert.Equal(t, 2, res.Duplicates)
		events, agg, _ := st.totals(t, "atomic-cust-4")
		assert.Equal(t, 1, events)
		assert.Equal(t, 1, agg)
	})
}

// TestKeyTableIsSoleArbiter proves ADR-020: events has no unique key, so the
// idempotency key claim alone must keep one event per identity, including when
// copies carry different timestamps (which the old (project, source, id,
// event_time) key could not have caught).
func TestKeyTableIsSoleArbiter(t *testing.T) {
	st := startIngestStacks(t)[config.IngestModeDirect]
	ctx := context.Background()
	bw := st.store.(eventstore.BatchWriter)

	const copies = 300
	var wg sync.WaitGroup
	var inserted, failed atomic.Int64
	for i := 0; i < copies; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			e := newDomainEvent("arbiter-1", "arbiter-cust", 1)
			e.Time = e.Time.Add(time.Duration(i) * time.Second) // same identity, different timestamps
			tx, err := st.db.Begin(ctx)
			if err != nil {
				failed.Add(1)
				return
			}
			defer func() { _ = tx.Rollback(ctx) }()
			res, err := bw.WriteBatch(ctx, tx, []domainEvent{e}, eventstore.WriteLive)
			if err != nil || tx.Commit(ctx) != nil {
				failed.Add(1)
				return
			}
			inserted.Add(int64(res.Inserted))
		}(i)
	}
	wg.Wait()

	assert.Zero(t, failed.Load())
	assert.EqualValues(t, 1, inserted.Load(), "exactly one copy may win the key")
	events, agg, value := st.totals(t, "arbiter-cust")
	assert.Equal(t, 1, events)
	assert.Equal(t, 1, agg)
	assert.True(t, value.Equal(decimal.NewFromInt(1)), "usage must be 1, got %s", value)
}

// TestWorkerIsolatesPoisonMessages: a message that can never be processed must
// not block, nor take down, the good events queued behind it, and must end up
// visible as dead instead of silently lost.
func TestWorkerIsolatesPoisonMessages(t *testing.T) {
	st := startIngestStacks(t)[config.IngestModeQueued]
	ctx := context.Background()
	customer := "poison-cust"

	// Three good events through the API.
	for i := 0; i < 3; i++ {
		code, _ := st.post(t, "/v1/events", ev(fmt.Sprintf("poison-good-%d", i), customer, 1))
		require.Equal(t, http.StatusAccepted, code)
	}
	// One event that passes JSON decoding but can never be stored (value overflow),
	// and one payload that cannot be decoded at all. Both bypass API validation.
	poison := newDomainEvent("poison-bad", customer, 1)
	poison.Data.Value = decimal.NewFromInt(10_000_000_000_000)
	b, err := json.Marshal(poison)
	require.NoError(t, err)
	_, err = st.db.Exec(ctx, `INSERT INTO event_queue (event_id, payload) VALUES ('poison-bad', $1)`, b)
	require.NoError(t, err)
	_, err = st.db.Exec(ctx, `INSERT INTO event_queue (event_id, payload) VALUES ('poison-garbage', '"not an event"')`)
	require.NoError(t, err)

	eventually(t, 30*time.Second, "good events counted", func() bool {
		_, agg, _ := st.totals(t, customer)
		return agg == 3
	})
	eventually(t, 30*time.Second, "queue drained to dead messages only", func() bool {
		return st.count(t, `SELECT count(*) FROM event_queue WHERE status = 'pending'`) == 0
	})
	assert.Equal(t, 2, st.count(t, `SELECT count(*) FROM event_queue WHERE status = 'dead'`),
		"unprocessable messages are parked as dead and stay visible")
	assert.Equal(t, 0, st.count(t, `SELECT count(*) FROM event_queue WHERE status = 'failed'`))
}
