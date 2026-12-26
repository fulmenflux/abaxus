package eventstore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

// TestClickhouseMirror checks the mirror's contract: ClickHouse holds exactly
// the events PostgreSQL stored, a replay after a crash leaves one copy, and a
// ClickHouse failure fails the batch so PostgreSQL rolls back with it.
func TestClickhouseMirror(t *testing.T) {
	pool := startPostgresContainer(t, "postgres:16-alpine")
	ch := startClickhouseContainer(t)
	pg := NewPostgres(pool)
	store := NewClickhouse(ch, pg)
	ctx := context.Background()
	at := time.Date(2026, 11, 3, 10, 0, 0, 123456000, time.UTC)

	mk := func(project, id, outcome, value string) domain.Event {
		props := json.RawMessage(fmt.Sprintf(`{"outcome_type":%q,"region":"eu"}`, outcome))
		return domain.Event{
			Seq: project + "-" + id, ID: id, Source: "/t", SpecVersion: "1.0", Type: "m", Subject: "c",
			Time: at, ReceivedAt: at.Add(time.Second), ProjectID: project, PayloadHash: fmt.Sprintf("%x", sha256.Sum256([]byte(id+"/"+value+"/"+outcome)))[:32],
			Data: domain.EventData{Value: decimal.RequireFromString(value), SubscriptionID: "sub", Properties: props},
		}
	}
	batch := func(store BatchWriter, evts []domain.Event, commit bool) (WriteResult, error) {
		t.Helper()
		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		res, err := store.WriteBatch(ctx, tx, evts, WriteLive)
		if err != nil || !commit {
			return res, err
		}
		return res, tx.Commit(ctx)
	}
	chCount := func(project string, final bool) int {
		t.Helper()
		f := ""
		if final {
			f = " FINAL"
		}
		var n uint64
		require.NoError(t, ch.QueryRowContext(ctx, `SELECT count() FROM events`+f+` WHERE project_id = ?`, project).Scan(&n))
		return int(n)
	}
	pgCount := func(q, project string) int {
		t.Helper()
		var n int
		require.NoError(t, pool.QueryRow(ctx, q, project).Scan(&n))
		return n
	}

	t.Run("only what PostgreSQL stored is mirrored, and reads back the same", func(t *testing.T) {
		evts := []domain.Event{mk("p1", "a", "ok", "1.5"), mk("p1", "b", "error", "2"), mk("p1", "a", "ok", "1.5")}
		res, err := batch(store, evts, true)
		require.NoError(t, err)
		require.Equal(t, 2, res.Inserted)
		require.Equal(t, 1, res.Duplicates)
		res, err = batch(store, []domain.Event{mk("p1", "b", "error", "9")}, true) // same id, other content
		require.NoError(t, err)
		require.Len(t, res.Conflicts, 1)
		require.Equal(t, 2, chCount("p1", false), "the duplicate and the conflict are not mirrored")

		f := ListFilter{ProjectID: "p1", CustomerID: "c", Limit: 10}
		fromPG, err := pg.ListEvents(ctx, f)
		require.NoError(t, err)
		fromCH, err := store.ListEvents(ctx, f)
		require.NoError(t, err)
		require.Len(t, fromCH, 2)
		for i := range fromPG {
			require.Equal(t, fromPG[i].Seq, fromCH[i].Seq)
			require.Equal(t, fromPG[i].ID, fromCH[i].ID)
			require.True(t, fromPG[i].Data.Value.Equal(fromCH[i].Data.Value), "value %s vs %s", fromPG[i].Data.Value, fromCH[i].Data.Value)
			require.True(t, fromPG[i].Time.Equal(fromCH[i].Time), "event time %s vs %s", fromPG[i].Time, fromCH[i].Time)
			require.True(t, fromPG[i].ReceivedAt.Equal(fromCH[i].ReceivedAt))
			require.Equal(t, fromPG[i].Data.SubscriptionID, fromCH[i].Data.SubscriptionID)
			require.JSONEq(t, string(fromPG[i].Data.Properties), string(fromCH[i].Data.Properties))
		}
	})

	t.Run("outcome_type filters lists and histograms", func(t *testing.T) {
		evts, err := store.ListEvents(ctx, ListFilter{ProjectID: "p1", OutcomeType: "error", Limit: 10})
		require.NoError(t, err)
		require.Len(t, evts, 1)
		require.Equal(t, "b", evts[0].ID)
		buckets, err := store.Histogram(ctx, HistogramFilter{ProjectID: "p1", OutcomeType: "ok", Granularity: "day",
			From: at.Add(-time.Hour), To: at.Add(time.Hour)})
		require.NoError(t, err)
		require.Len(t, buckets, 1)
		require.EqualValues(t, 1, buckets[0].Count)
		require.Equal(t, "1.5", buckets[0].TotalValue.String())
	})

	t.Run("a replay after a crash before commit leaves one copy", func(t *testing.T) {
		evts := []domain.Event{mk("p2", "x", "ok", "1"), mk("p2", "y", "ok", "1")}
		_, err := batch(store, evts, false) // mirrored, then PostgreSQL rolls back
		require.NoError(t, err)
		require.Equal(t, 2, chCount("p2", false))
		require.Zero(t, pgCount(`SELECT count(*) FROM events WHERE project_id = $1`, "p2"))

		// Same events, other order: same token, the block is dropped.
		res, err := batch(store, []domain.Event{evts[1], evts[0]}, true)
		require.NoError(t, err)
		require.Equal(t, 2, res.Inserted)
		require.Equal(t, 2, chCount("p2", false), "the replayed block is deduplicated at insert")
		require.Equal(t, 2, pgCount(`SELECT count(*) FROM events WHERE project_id = $1`, "p2"))

		// A replay cut differently (other token) is merged by the engine;
		// FINAL reads one copy before any merge happens.
		_, err = batch(store, []domain.Event{mk("p2", "z", "ok", "1")}, false)
		require.NoError(t, err)
		res, err = batch(store, []domain.Event{mk("p2", "z", "ok", "1"), mk("p2", "w", "ok", "1")}, true)
		require.NoError(t, err)
		require.Equal(t, 2, res.Inserted)
		require.Equal(t, 5, chCount("p2", false), "z twice until a merge")
		require.Equal(t, 4, chCount("p2", true))
		evtsCH, err := store.ListEvents(ctx, ListFilter{ProjectID: "p2", Limit: 10})
		require.NoError(t, err)
		require.Len(t, evtsCH, 4)
		require.Equal(t, 4, pgCount(`SELECT event_count FROM usage_aggregates WHERE project_id = $1`, "p2"), "counted once")
	})

	t.Run("a ClickHouse failure fails the batch and PostgreSQL rolls back", func(t *testing.T) {
		broken := NewClickhouse(closedClickhouse(t, ch), pg)
		_, err := batch(broken, []domain.Event{mk("p3", "q", "ok", "1")}, true)
		require.Error(t, err)
		require.Zero(t, pgCount(`SELECT count(*) FROM events WHERE project_id = $1`, "p3"))
		require.Zero(t, pgCount(`SELECT count(*) FROM idempotency_keys WHERE project_id = $1`, "p3"))
		require.Zero(t, pgCount(`SELECT count(*) FROM usage_aggregates WHERE project_id = $1`, "p3"))

		inserted, err := broken.Ingest(ctx, mk("p3", "r", "ok", "1"))
		require.Error(t, err)
		require.False(t, inserted)
		require.Zero(t, pgCount(`SELECT count(*) FROM idempotency_keys WHERE project_id = $1`, "p3"), "the single path rolls back too")

		// Once ClickHouse is back, the retry goes through.
		res, err := batch(store, []domain.Event{mk("p3", "q", "ok", "1")}, true)
		require.NoError(t, err)
		require.Equal(t, 1, res.Inserted)
		require.Equal(t, 1, chCount("p3", true))
	})

	t.Run("the queue depth is PostgreSQL's", func(t *testing.T) {
		_, err := pool.Exec(ctx, `INSERT INTO event_queue (event_id, payload) VALUES ('m1', '{}')`)
		require.NoError(t, err)
		require.EqualValues(t, 1, store.QueueDepth(ctx))
	})
}

// closedClickhouse returns a ClickHouse handle that is already closed, so
// every statement on it fails as with a server that is down.
func closedClickhouse(t *testing.T, _ *sql.DB) *sql.DB {
	t.Helper()
	db, err := sql.Open("clickhouse", "clickhouse://nobody@127.0.0.1:1/none")
	require.NoError(t, err)
	require.NoError(t, db.Close())
	return db
}
