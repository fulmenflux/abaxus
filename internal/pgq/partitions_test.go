package pgq

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/migrations"
	"github.com/abaxus/abaxus-api/internal/pgdb"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

// setupPartitionTestDB starts a real Postgres container, runs the full
// migration script (so events ends up partitioned exactly as in
// production), and returns a pool plus a cleanup func.
func setupPartitionTestDB(t *testing.T) (*pgxpool.Pool, context.Context) {
	t.Helper()
	ctx := context.Background()

	pgCtr, err := postgres.RunContainer(ctx,
		testcontainers.WithImage("postgres:16-alpine"),
		postgres.WithDatabase("abaxus_pgq_test"),
		postgres.WithUsername("abaxus"),
		postgres.WithPassword("abaxus"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).WithStartupTimeout(60*time.Second),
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
	return pool, ctx
}

func TestEnsureFuturePartitions(t *testing.T) {
	pool, ctx := setupPartitionTestDB(t)

	now := time.Now().UTC()
	require.NoError(t, ensureFuturePartitions(ctx, pool, 3))

	for i := 0; i <= 3; i++ {
		monthStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC).AddDate(0, i, 0)
		name := partitionName(monthStart)
		var exists bool
		require.NoError(t, pool.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM pg_class WHERE relname = $1)`, name).Scan(&exists))
		require.True(t, exists, "expected partition %s to exist", name)
	}

	// Calling again must be a no-op, not an error (CREATE TABLE IF NOT EXISTS).
	require.NoError(t, ensureFuturePartitions(ctx, pool, 3))
}

func TestDropExpiredPartitions(t *testing.T) {
	pool, ctx := setupPartitionTestDB(t)

	now := time.Now().UTC()
	oldMonth := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC).AddDate(0, -5, 0)
	oldName := partitionName(oldMonth)
	_, err := pool.Exec(ctx, fmt.Sprintf(
		`CREATE TABLE IF NOT EXISTS %s PARTITION OF events FOR VALUES FROM ('%s') TO ('%s')`,
		oldName, oldMonth.Format(time.RFC3339), oldMonth.AddDate(0, 1, 0).Format(time.RFC3339)))
	require.NoError(t, err)

	require.NoError(t, ensureFuturePartitions(ctx, pool, 1))

	dropped, err := dropExpiredPartitions(ctx, pool, 3) // retain 3 months
	require.NoError(t, err)
	require.Contains(t, dropped, oldName, "a 5-month-old partition must be dropped under a 3-month retention")

	var stillExists bool
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_class WHERE relname = $1)`, oldName).Scan(&stillExists))
	require.False(t, stillExists)

	// events_default must never be dropped — it isn't a dated partition.
	var defaultExists bool
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_class WHERE relname = 'events_default')`).Scan(&defaultExists))
	require.True(t, defaultExists)

	// retentionMonths <= 0 disables dropping entirely.
	dropped, err = dropExpiredPartitions(ctx, pool, 0)
	require.NoError(t, err)
	require.Empty(t, dropped)
}

func TestParsePartitionMonth(t *testing.T) {
	m, ok := parsePartitionMonth("events_2026_03")
	require.True(t, ok)
	require.Equal(t, time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), m)

	_, ok = parsePartitionMonth("events_default")
	require.False(t, ok)

	_, ok = parsePartitionMonth("something_else")
	require.False(t, ok)
}
