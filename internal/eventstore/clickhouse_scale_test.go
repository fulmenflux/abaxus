package eventstore

import (
	"context"
	"fmt"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

// TestClickhouseMirrorCost measures what the mirror adds to a batch write,
// and a block insert against the one-statement-per-event insert the store
// used before. A measurement, not a check:
//
//	CH_MIRROR_BENCH=1 go test ./internal/eventstore -run TestClickhouseMirrorCost -v
func TestClickhouseMirrorCost(t *testing.T) {
	if os.Getenv("CH_MIRROR_BENCH") == "" {
		t.Skip("set CH_MIRROR_BENCH=1 to measure the ClickHouse mirror")
	}
	pool := startPostgresContainer(t, "postgres:16-alpine")
	ch := startClickhouseContainer(t)
	ctx := context.Background()
	const batches, size = 30, 1000
	at := time.Date(2026, 11, 3, 10, 0, 0, 0, time.UTC)
	mkBatch := func(prefix string, b int) []domain.Event {
		evts := make([]domain.Event, size)
		for i := range evts {
			id := fmt.Sprintf("%s-%d-%d", prefix, b, i)
			evts[i] = domain.Event{Seq: id, ID: id, Source: "/bench", SpecVersion: "1.0", Type: "m",
				Subject: fmt.Sprintf("c%d", i%100), Time: at.Add(time.Duration(i) * time.Second), ReceivedAt: at,
				ProjectID: "proj_default", PayloadHash: fmt.Sprintf("%032d", i),
				Data: domain.EventData{Value: decimal.NewFromInt(int64(i % 7)), Properties: []byte(`{"outcome_type":"ok","model":"m1"}`)}}
		}
		return evts
	}
	run := func(name string, bw BatchWriter) {
		took := make([]time.Duration, batches)
		for b := range took {
			evts := mkBatch(name, b)
			t0 := time.Now()
			tx, err := pool.Begin(ctx)
			require.NoError(t, err)
			_, err = bw.WriteBatch(ctx, tx, evts, WriteLive)
			require.NoError(t, err)
			require.NoError(t, tx.Commit(ctx))
			took[b] = time.Since(t0)
		}
		sort.Slice(took, func(i, j int) bool { return took[i] < took[j] })
		t.Logf("%s: batches=%d size=%d p50=%s p95=%s", name, batches, size,
			took[batches/2].Round(100*time.Microsecond), took[batches*95/100].Round(100*time.Microsecond))
	}
	run("postgres", NewPostgres(pool))
	run("postgres+clickhouse-mirror", NewClickhouse(ch, NewPostgres(pool)))

	// The previous Ingest: one INSERT statement per event.
	evts := mkBatch("single", 0)
	t0 := time.Now()
	for i := range evts {
		e := &evts[i]
		_, err := ch.ExecContext(ctx, `INSERT INTO events
			(project_id, subject, type, event_time, source, id, seq, specversion, subscription_id, value, received_at, properties)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			e.ProjectID, e.Subject, e.Type, e.Time, e.Source, e.ID, e.Seq, e.SpecVersion, e.Data.SubscriptionID, e.Data.Value, e.ReceivedAt, string(e.Data.Properties))
		require.NoError(t, err)
	}
	perEvent := time.Since(t0)
	t0 = time.Now()
	require.NoError(t, NewClickhouse(ch, NewPostgres(pool)).mirror(ctx, mkBatch("block", 0)))
	block := time.Since(t0)
	var parts uint64
	require.NoError(t, ch.QueryRowContext(ctx, `SELECT count() FROM system.parts WHERE table = 'events' AND active`).Scan(&parts))
	t.Logf("1000 events into ClickHouse: one statement each=%s (one part each before merges) one block=%s; active parts now=%d",
		perEvent.Round(time.Millisecond), block.Round(time.Millisecond), parts)
}
