package pipeline

// Integration tests: a real Redpanda broker and a real PostgreSQL, the whole
// path from the gateway to the aggregates, with copies, conflicts and crashes.

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/migrations"
	"github.com/abaxus/abaxus-api/internal/pgdb"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

const redpandaImage = "docker.redpanda.com/redpandadata/redpanda:v25.1.7"

type env struct {
	brokers string
	db      *pgxpool.Pool
}

func startEnv(t *testing.T) *env {
	t.Helper()
	if testing.Short() {
		t.Skip("needs docker")
	}
	ctx := context.Background()

	pg, err := postgres.Run(ctx, "postgres:16-alpine",
		postgres.WithDatabase("pipe"), postgres.WithUsername("abaxus"), postgres.WithPassword("abaxus"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").
			WithOccurrence(2).WithStartupTimeout(60*time.Second)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = pg.Terminate(ctx) })
	dsn, err := pg.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)
	pool, err := pgdb.New(ctx, dsn, pgdb.PoolOptions{MaxConns: 16, MinConns: 2,
		MaxConnLifetime: 5 * time.Minute, MaxConnIdleTime: time.Minute})
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	require.NoError(t, migrations.Run(ctx, pool))
	_, err = pool.Exec(ctx, `INSERT INTO metrics (key, display_name, aggregation_type, value_type, project_id)
		VALUES ('m','m','sum','integer','proj_default') ON CONFLICT DO NOTHING`)
	require.NoError(t, err)

	// A fixed host port, so the address the broker advertises is the one the
	// test dials.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := l.Addr().(*net.TCPAddr).Port
	require.NoError(t, l.Close())
	rp, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Started: true,
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        redpandaImage,
			ExposedPorts: []string{fmt.Sprintf("%d:%d/tcp", port, port)},
			Cmd: []string{"redpanda", "start", "--mode", "dev-container", "--smp", "1", "--memory", "1G",
				"--node-id", "0", "--check=false",
				"--kafka-addr", fmt.Sprintf("PLAINTEXT://0.0.0.0:%d", port),
				"--advertise-kafka-addr", fmt.Sprintf("PLAINTEXT://127.0.0.1:%d", port)},
			WaitingFor: wait.ForLog("Successfully started Redpanda").WithStartupTimeout(120 * time.Second),
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = rp.Terminate(ctx) })
	return &env{brokers: fmt.Sprintf("127.0.0.1:%d", port), db: pool}
}

// rig is one pipeline (own topics, own key store) over a shared environment.
type rig struct {
	t      *testing.T
	env    *env
	cfg    config.PipelineConfig
	topics Topics
	gw     *Gateway
	proj   string
}

var rigSeq atomic.Int32

func newRig(t *testing.T, e *env, partitions int) *rig {
	t.Helper()
	n := rigSeq.Add(1)
	cfg := config.PipelineConfig{
		Brokers: e.brokers, TopicPrefix: fmt.Sprintf("t%d", n), Partitions: partitions, Replication: 1,
		DataDir: t.TempDir(), SinkWorkers: 2, KeyStoreNoSync: true,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	topics, err := EnsureTopics(ctx, cfg)
	require.NoError(t, err)
	proj := fmt.Sprintf("proj_p%d", n)
	_, err = e.db.Exec(ctx, `INSERT INTO projects (id, name, status) VALUES ($1,$1,'active') ON CONFLICT DO NOTHING`, proj)
	require.NoError(t, err)
	_, err = e.db.Exec(ctx, `INSERT INTO metrics (key, display_name, aggregation_type, value_type, project_id)
		VALUES ('m','m','sum','integer',$1) ON CONFLICT DO NOTHING`, proj)
	require.NoError(t, err)
	gw := NewGateway(cfg, topics)
	t.Cleanup(func() { _ = gw.Close() })
	return &rig{t: t, env: e, cfg: cfg, topics: topics, gw: gw, proj: proj}
}

func (r *rig) event(id, customer string, value int64, hash string) domain.Event {
	now := time.Now().UTC()
	if hash == "" {
		hash = fmt.Sprintf("%s-%d", id, value)
	}
	return domain.Event{Seq: idgen.NewULID(), ID: id, Source: "src", SpecVersion: "1.0", Type: "m",
		Subject: customer, Time: now, ReceivedAt: now, ProjectID: r.proj,
		Data: domain.EventData{Value: decimal.NewFromInt(value)}, PayloadHash: hash}
}

// start runs the dedup stage and the sink until the returned stop is called.
func (r *rig) start() (stage *Stage, sink *Sink, stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	log := zerolog.Nop()
	stage = r.stage(ctx)
	bw := eventstore.NewPostgres(r.env.db)
	sink = NewSink(r.env.db, bw, r.cfg, r.topics, log)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = stage.Run(ctx) }()
	go func() { defer wg.Done(); sink.Run(ctx) }()
	return stage, sink, func() { cancel(); wg.Wait() }
}

func (r *rig) stage(ctx context.Context) *Stage {
	s, err := NewStage(ctx, r.cfg, r.topics, zerolog.Nop())
	require.NoError(r.t, err)
	return s
}

func (r *rig) counted() (events, aggEvents int64, aggValue decimal.Decimal) {
	ctx := context.Background()
	require.NoError(r.t, r.env.db.QueryRow(ctx, `SELECT count(*) FROM events WHERE project_id = $1`, r.proj).Scan(&events))
	require.NoError(r.t, r.env.db.QueryRow(ctx,
		`SELECT COALESCE(sum(event_count),0), COALESCE(sum(agg_value),0) FROM usage_aggregates WHERE project_id = $1`, r.proj).
		Scan(&aggEvents, &aggValue))
	return
}

func eventually(t *testing.T, d time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if ok() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}

// settle waits for the pipeline to go quiet, then returns the final counts.
// Quiet means the counts did not move for two seconds.
func (r *rig) settle(want int64) (events, aggEvents int64, aggValue decimal.Decimal) {
	last, since := int64(-1), time.Now()
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		events, aggEvents, aggValue = r.counted()
		if events != last {
			last, since = events, time.Now()
		}
		if events >= want && time.Since(since) > 2*time.Second {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	r.t.Fatalf("pipeline did not settle: %d events counted, wanted %d", events, want)
	return
}

func TestPipeline(t *testing.T) {
	e := startEnv(t)

	t.Run("copies from many producers are counted once and conflicts are recorded", func(t *testing.T) {
		r := newRig(t, e, 4)
		_, sink, stop := r.start()
		defer stop()

		const n = 2000
		var wantValue int64
		var batches [][]domain.Event
		for i := 0; i < n; i += 100 {
			var b []domain.Event
			for j := i; j < i+100; j++ {
				b = append(b, r.event(fmt.Sprintf("e%d", j), fmt.Sprintf("c%d", j%17), int64(j%5+1), ""))
				wantValue += int64(j%5 + 1)
			}
			batches = append(batches, b)
		}
		// Every batch is sent three times, concurrently, through two gateways.
		gw2 := NewGateway(r.cfg, r.topics)
		defer func() { _ = gw2.Close() }()
		var wg sync.WaitGroup
		for copyNo := 0; copyNo < 3; copyNo++ {
			for _, b := range batches {
				wg.Add(1)
				go func() {
					defer wg.Done()
					g := r.gw
					if copyNo == 1 {
						g = gw2
					}
					require.NoError(t, g.Publish(context.Background(), b))
				}()
			}
		}
		wg.Wait()
		// Five identities reused with different content.
		var bad []domain.Event
		for j := 0; j < 5; j++ {
			bad = append(bad, r.event(fmt.Sprintf("e%d", j), "c0", 99, "different"))
		}
		require.NoError(t, r.gw.Publish(context.Background(), bad))

		events, aggEvents, aggValue := r.settle(n)
		require.EqualValues(t, n, events, "each identity counted once")
		require.EqualValues(t, n, aggEvents)
		require.True(t, aggValue.Equal(decimal.NewFromInt(wantValue)), "aggregate %s != %d", aggValue, wantValue)

		var anomalies int
		eventually(t, 30*time.Second, "anomalies recorded", func() bool {
			require.NoError(t, e.db.QueryRow(context.Background(),
				`SELECT count(*) FROM ingest_anomalies WHERE project_id=$1 AND kind='payload_conflict'`, r.proj).Scan(&anomalies))
			return anomalies == 5
		})
		require.Zero(t, sink.Stats().Dead)
	})

	t.Run("a raw log holding both record formats is read as one (rolling upgrade)", func(t *testing.T) {
		r := newRig(t, e, 2)
		_, sink, stop := r.start()
		defer stop()

		binCfg := r.cfg
		binCfg.RecordFormat = RecordFormatBinary
		gwBin := NewGateway(binCfg, r.topics)
		defer func() { _ = gwBin.Close() }()

		// Pairs with the same content under different ids: "j<i>" from the old
		// JSON writer, "b<i>" from the binary one. Each event is also sent again
		// by the other writer, as a producer retrying through an upgraded
		// gateway would.
		const n = 200
		received := time.Date(2026, 12, 25, 9, 0, 0, 0, time.UTC)
		var viaJSON, viaBinary []domain.Event
		for i := range n {
			ev := r.event("", fmt.Sprintf("c%d", i%7), 0, "")
			ev.Data.Value = decimal.RequireFromString(fmt.Sprintf("%d.250", i))
			ev.Data.SubscriptionID = "sub_1"
			ev.Data.Properties = json.RawMessage(fmt.Sprintf(`{"region": "eu", "n": %d, "name": "Zoë"}`, i))
			ev.Time = received.Add(-time.Duration(i) * time.Second).In(time.FixedZone("", 3600))
			ev.ReceivedAt = received
			j, b := ev, ev
			j.ID, j.PayloadHash = fmt.Sprintf("j%d", i), fmt.Sprintf("h%d", i)
			b.ID, b.PayloadHash, b.Seq = fmt.Sprintf("b%d", i), fmt.Sprintf("h%d", i), idgen.NewULID()
			viaJSON, viaBinary = append(viaJSON, j), append(viaBinary, b)
		}
		ctx := context.Background()
		require.NoError(t, r.gw.Publish(ctx, viaJSON))
		require.NoError(t, gwBin.Publish(ctx, viaBinary))
		require.NoError(t, gwBin.Publish(ctx, viaJSON))
		require.NoError(t, r.gw.Publish(ctx, viaBinary))
		// A conflicting copy in binary of an identity first written as JSON.
		conflict := viaJSON[0]
		conflict.PayloadHash = "different"
		require.NoError(t, gwBin.Publish(ctx, []domain.Event{conflict}))

		events, aggEvents, _ := r.settle(2 * n)
		require.EqualValues(t, 2*n, events, "each identity counted once across formats")
		require.EqualValues(t, 2*n, aggEvents)

		// Every pair is stored identically.
		var differing int
		require.NoError(t, e.db.QueryRow(ctx, `
			SELECT count(*) FROM events j JOIN events b
			  ON b.project_id = j.project_id AND b.id = 'b' || substr(j.id, 2)
			 WHERE j.project_id = $1 AND j.id LIKE 'j%'
			   AND (j.specversion, j.type, j.subject, j.subscription_id, j.value, j.event_time, j.received_at, j.properties)
			       IS DISTINCT FROM
			       (b.specversion, b.type, b.subject, b.subscription_id, b.value, b.event_time, b.received_at, b.properties)`,
			r.proj).Scan(&differing))
		require.Zero(t, differing)
		var pairs int
		require.NoError(t, e.db.QueryRow(ctx, `SELECT count(*) FROM events WHERE project_id = $1 AND id LIKE 'b%'
			AND value = 7.25 AND properties = '{"n": 7, "name": "Zoë", "region": "eu"}'::jsonb`, r.proj).Scan(&pairs))
		require.Equal(t, 1, pairs, "binary record stored with its value and properties")

		// The anomaly names the event and carries its JSON, though it came as binary.
		var eventID, payload string
		eventually(t, 30*time.Second, "conflict recorded", func() bool {
			err := e.db.QueryRow(ctx, `SELECT event_id, payload::text FROM ingest_anomalies
				WHERE project_id = $1 AND kind = 'payload_conflict'`, r.proj).Scan(&eventID, &payload)
			return err == nil
		})
		require.Equal(t, "j0", eventID)
		require.Contains(t, payload, `"id": "j0"`)
		require.Zero(t, sink.Stats().Dead)
	})

	t.Run("a crash between publishing and committing changes nothing", func(t *testing.T) {
		r := newRig(t, e, 2)
		const n = 600
		var batch []domain.Event
		for i := 0; i < n; i++ {
			batch = append(batch, r.event(fmt.Sprintf("x%d", i), "cust", 1, ""))
		}
		require.NoError(t, r.gw.Publish(context.Background(), batch))

		// First life of the stage: it decides every record and publishes the
		// outputs, then "crashes" before committing keys and offsets.
		ctx := context.Background()
		s := r.stage(ctx)
		for p := range 2 {
			msgs := readAll(t, r, p)
			d, err := s.decide(msgs)
			require.NoError(t, err)
			require.NoError(t, s.publish(ctx, d))
		}
		require.NoError(t, s.store.Close())
		_ = s.accepted.Close()
		_ = s.anomalies.Close()

		// Second life: nothing was committed, so it replays everything and
		// publishes every accepted event a second time.
		_, sink, stop := r.start()
		defer stop()
		events, aggEvents, aggValue := r.settle(n)
		require.EqualValues(t, n, events)
		require.EqualValues(t, n, aggEvents)
		require.True(t, aggValue.Equal(decimal.NewFromInt(n)))
		eventually(t, 30*time.Second, "replayed outputs absorbed as duplicates", func() bool {
			return sink.Stats().Duplicates >= n
		})
	})

	t.Run("restarting the stage mid-stream loses and doubles nothing", func(t *testing.T) {
		r := newRig(t, e, 4)
		stage, _, stop := r.start()

		const n = 3000
		var sent atomic.Int64
		done := make(chan struct{})
		go func() {
			defer close(done)
			for i := 0; i < n; i += 50 {
				var b []domain.Event
				for j := i; j < i+50; j++ {
					b = append(b, r.event(fmt.Sprintf("y%d", j), "cust", 1, ""))
				}
				require.NoError(t, r.gw.Publish(context.Background(), b))
				// The producer retries what it is not sure about.
				require.NoError(t, r.gw.Publish(context.Background(), b[:10]))
				sent.Add(50)
				time.Sleep(5 * time.Millisecond)
			}
		}()
		eventually(t, 60*time.Second, "some events decided", func() bool { return stage.Stats().Read > 300 })
		stop() // kill the stage and the sink while the producer is still sending
		_, _, stop = r.start()
		defer stop()
		<-done

		events, aggEvents, aggValue := r.settle(n)
		require.EqualValues(t, n, events)
		require.EqualValues(t, n, aggEvents)
		require.True(t, aggValue.Equal(decimal.NewFromInt(n)))
	})
}

// readAll reads every record currently in a raw partition from the start.
func readAll(t *testing.T, r *rig, p int) []kafkaMessage {
	t.Helper()
	return fetchPartition(t, r.cfg.Brokers, r.topics.Raw, p)
}
