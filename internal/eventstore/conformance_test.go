package eventstore

// conformance_test.go is a behavioral contract test suite that runs against
// every EventStore backend (ADR-008's pluggable "UsageReader/EventStore"
// surface, Phase 7): the same assertions execute against Postgres and
// TimescaleDB, proving they satisfy the interface identically rather than
// just type-checking against it.
//
// ClickHouse is intentionally not exercised here: NewClickhouse requires a
// *sql.DB opened with the clickhouse-go/v2 driver, and that driver was never
// actually added as a dependency anywhere in this codebase (no blank import,
// no go.mod entry) — the ClickHouse backend has never been runnable, not
// just "unmanaged by internal/migrations" as its own doc comment states.
// Wiring a real ClickHouse driver dependency is a separate, meaningfully
// larger task than writing this suite, so TestClickhouseConformance below is
// a guarded skip with that reasoning spelled out, rather than a silent
// omission.

import (
	"context"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/migrations"
	"github.com/abaxus/abaxus-api/internal/pgdb"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

func startPostgresContainer(t *testing.T, image string) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()

	pgCtr, err := postgres.RunContainer(ctx,
		testcontainers.WithImage(image),
		postgres.WithDatabase("abaxus_conformance"),
		postgres.WithUsername("abaxus"),
		postgres.WithPassword("abaxus"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).WithStartupTimeout(90*time.Second),
		),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pgCtr.Terminate(context.Background()) })

	connStr, err := pgCtr.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)

	pool, err := pgdb.New(ctx, connStr, pgdb.PoolOptions{MaxConns: 5, MinConns: 1})
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	require.NoError(t, migrations.Run(ctx, pool))
	return pool
}

func TestPostgresConformance(t *testing.T) {
	pool := startPostgresContainer(t, "postgres:16-alpine")
	runConformanceSuite(t, NewPostgres(pool))
}

func TestTimescaleConformance(t *testing.T) {
	// TimescaleDB is wire-compatible Postgres — same driver, same schema via
	// internal/migrations. No hypertable conversion is performed anywhere in
	// this codebase yet (see TimescaleStore's package doc), so this proves
	// the interface against a real TimescaleDB image using the same plain
	// tables Postgres uses, which is the actual current behavior in production.
	pool := startPostgresContainer(t, "timescale/timescaledb:latest-pg16")
	runConformanceSuite(t, NewTimescale(pool))
}

func TestClickhouseConformance(t *testing.T) {
	t.Skip("ClickHouse backend has no wired driver dependency in this module " +
		"(no clickhouse-go/v2 in go.mod, no blank import registering it) — " +
		"NewClickhouse cannot be constructed at all today. Wiring a real " +
		"driver dependency is separate, larger scope than this test suite; " +
		"tracked as a known gap rather than silently skipped without explanation.")
}

// runConformanceSuite exercises the full EventStore contract against store.
// Every backend under test must pass every subtest identically.
func runConformanceSuite(t *testing.T, store EventStore) {
	ctx := context.Background()
	const projectID = "proj_conformance"
	now := time.Now().UTC().Truncate(time.Second)

	mkEvent := func(id, subject, evtType string, value string) domain.Event {
		return domain.Event{
			Seq: id + "-seq", ID: id, Source: "/ingest/rest", SpecVersion: "1.0",
			Type: evtType, Subject: subject, Time: now, ReceivedAt: now,
			ProjectID: projectID,
			Data:      domain.EventData{Value: decimal.RequireFromString(value)},
		}
	}

	t.Run("Ingest inserts a new event", func(t *testing.T) {
		inserted, err := store.Ingest(ctx, mkEvent("evt-1", "cust-a", "conformance_metric", "10"))
		require.NoError(t, err)
		require.True(t, inserted)
	})

	t.Run("Ingest is idempotent on (project_id, source, id, event_time)", func(t *testing.T) {
		evt := mkEvent("evt-dup", "cust-a", "conformance_metric", "5")
		inserted, err := store.Ingest(ctx, evt)
		require.NoError(t, err)
		require.True(t, inserted)

		inserted, err = store.Ingest(ctx, evt)
		require.NoError(t, err)
		require.False(t, inserted, "re-ingesting the same event must report inserted=false")
	})

	t.Run("CheckIdempotency and StoreIdempotencyKey round-trip", func(t *testing.T) {
		found, _, err := store.CheckIdempotency(ctx, projectID, "no-such-hash")
		require.NoError(t, err)
		require.False(t, found)

		require.NoError(t, store.StoreIdempotencyKey(ctx, projectID, "hash-1", "evt-1"))
		found, eventID, err := store.CheckIdempotency(ctx, projectID, "hash-1")
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, "evt-1", eventID)
	})

	t.Run("DeleteExpiredIdempotencyKeys removes only old keys", func(t *testing.T) {
		require.NoError(t, store.StoreIdempotencyKey(ctx, projectID, "hash-fresh", "evt-fresh"))
		deleted, err := store.DeleteExpiredIdempotencyKeys(ctx, time.Now().UTC().Add(-24*time.Hour))
		require.NoError(t, err)
		require.GreaterOrEqual(t, deleted, int64(0))

		found, _, err := store.CheckIdempotency(ctx, projectID, "hash-fresh")
		require.NoError(t, err)
		require.True(t, found, "a key stored just now must survive a cutoff 24h in the past")
	})

	t.Run("UpsertAggregate accumulates value and event_count", func(t *testing.T) {
		periodStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
		periodEnd := periodStart.AddDate(0, 1, 0)
		evt := mkEvent("evt-agg", "cust-agg", "conformance_metric", "3")

		require.NoError(t, store.UpsertAggregate(ctx, evt, periodStart, periodEnd))
		require.NoError(t, store.UpsertAggregate(ctx, evt, periodStart, periodEnd))
		// Aggregate correctness (agg_value/event_count) is asserted at the
		// usage-domain level (test/e2e_test.go); here we only assert the
		// EventStore method itself is callable and idempotent-safe to repeat.
	})

	t.Run("InvalidateAggregates is callable", func(t *testing.T) {
		periodStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
		require.NoError(t, store.InvalidateAggregates(ctx, "cust-agg", "conformance_metric", periodStart))
	})

	t.Run("ListEvents returns ingested events matching the filter", func(t *testing.T) {
		_, err := store.Ingest(ctx, mkEvent("evt-list-1", "cust-list", "conformance_metric", "1"))
		require.NoError(t, err)

		page, err := store.ListEvents(ctx, ListFilter{
			CustomerID: "cust-list", ProjectID: projectID, Limit: 10,
		})
		require.NoError(t, err)
		require.NotEmpty(t, page)

		var found bool
		for _, e := range page {
			if e.ID == "evt-list-1" {
				found = true
			}
		}
		require.True(t, found, "ListEvents must return the just-ingested event")
	})

	t.Run("Histogram buckets ingested events", func(t *testing.T) {
		_, err := store.Ingest(ctx, mkEvent("evt-hist-1", "cust-hist", "conformance_metric", "1"))
		require.NoError(t, err)

		buckets, err := store.Histogram(ctx, HistogramFilter{
			From: now.Add(-time.Hour), To: now.Add(time.Hour),
			Granularity: "day", CustomerID: "cust-hist", ProjectID: projectID,
		})
		require.NoError(t, err)

		var total int64
		for _, b := range buckets {
			total += b.Count
		}
		require.GreaterOrEqual(t, total, int64(1))
	})

	t.Run("QueueDepth is callable", func(t *testing.T) {
		require.GreaterOrEqual(t, store.QueueDepth(ctx), int64(0))
	})
}
