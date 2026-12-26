package eventstore

import (
	"context"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/migrations"
	"github.com/abaxus/abaxus-api/internal/pgdb"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// TestClickhouseRefillFromPostgres runs the refill statement documented in
// docs/operations.md: an empty mirror is loaded from PostgreSQL's events
// table with ClickHouse's postgresql() table function, and loading twice
// still reads one copy of each event.
func TestClickhouseRefillFromPostgres(t *testing.T) {
	ctx := context.Background()
	nw, err := network.New(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = nw.Remove(context.Background()) })

	pgCtr, err := postgres.Run(ctx, "postgres:16-alpine",
		postgres.WithDatabase("abaxus"), postgres.WithUsername("abaxus"), postgres.WithPassword("abaxus"),
		network.WithNetwork([]string{"pg"}, nw),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").
			WithOccurrence(2).WithStartupTimeout(90*time.Second)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = pgCtr.Terminate(context.Background()) })
	dsn, err := pgCtr.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)
	pool, err := pgdb.New(ctx, dsn, pgdb.PoolOptions{MaxConns: 3, MinConns: 1})
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	require.NoError(t, migrations.Run(ctx, pool))
	_, err = pool.Exec(ctx, `
		INSERT INTO events (seq, id, source, type, subject, subscription_id, value, event_time, properties, project_id) VALUES
		  ('s1', 'e1', '/t', 'm', 'c', 'sub', 1.25, '2026-11-03 10:00:00.123456+00', '{"outcome_type":"ok"}', 'p'),
		  ('s2', 'e2', '/t', 'm', 'c', NULL,  2,    '2026-11-04 10:00:00+00',        NULL,                    'p')`)
	require.NoError(t, err)

	ch := startClickhouseContainer(t, network.WithNetwork([]string{"ch"}, nw))
	const refill = `
		INSERT INTO events (project_id, subject, type, event_time, source, id, seq,
		                    specversion, subscription_id, value, received_at, properties)
		SELECT project_id, subject, type, event_time, source, id, seq, specversion,
		       coalesce(subscription_id, ''), value, received_at, coalesce(properties, '')
		FROM postgresql('pg:5432', 'abaxus', 'events', 'abaxus', 'abaxus')`
	for i := 0; i < 2; i++ {
		_, err = ch.ExecContext(ctx, refill)
		require.NoError(t, err, "refill %d", i+1)
	}

	store := NewClickhouse(ch, NewPostgres(pool))
	evts, err := store.ListEvents(ctx, ListFilter{ProjectID: "p", Limit: 10})
	require.NoError(t, err)
	require.Len(t, evts, 2)
	require.Equal(t, "1.25", evts[0].Data.Value.String())
	require.True(t, evts[0].Time.Equal(time.Date(2026, 11, 3, 10, 0, 0, 123456000, time.UTC)), "%s", evts[0].Time)
	require.JSONEq(t, `{"outcome_type":"ok"}`, string(evts[0].Data.Properties))
	require.Equal(t, "", evts[1].Data.SubscriptionID)
	ok, err := store.ListEvents(ctx, ListFilter{ProjectID: "p", OutcomeType: "ok", Limit: 10})
	require.NoError(t, err)
	require.Len(t, ok, 1)
}
