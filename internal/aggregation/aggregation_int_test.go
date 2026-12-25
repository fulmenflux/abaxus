package aggregation

import (
	"context"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/migrations"
	"github.com/abaxus/abaxus-api/internal/pgdb"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

func startPostgres(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	ctr, err := postgres.Run(ctx, "postgres:16-alpine",
		postgres.WithDatabase("abaxus_agg"),
		postgres.WithUsername("abaxus"),
		postgres.WithPassword("abaxus"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).WithStartupTimeout(90*time.Second),
		),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ctr.Terminate(context.Background()) })
	dsn, err := ctr.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)
	pool, err := pgdb.New(ctx, dsn, pgdb.PoolOptions{MaxConns: 4, MinConns: 1})
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	require.NoError(t, migrations.Run(ctx, pool))
	return pool
}

func insertEvent(t *testing.T, pool *pgxpool.Pool, project, id, subject, typ string, value int64, at time.Time) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`INSERT INTO events (seq, id, source, specversion, type, subject, subscription_id, value, event_time, received_at, project_id)
		 VALUES ($1, $2, 'src', '1.0', $3, $4, '', $5, $6, $6, $7)`,
		project+"-"+id, id, typ, subject, value, at, project)
	require.NoError(t, err)
}

// TestAggregateTypes runs every aggregation type against real rows. Each type
// is a different SQL expression; before this test the "last" type had never
// been executed by any test.
func TestAggregateTypes(t *testing.T) {
	pool := startPostgres(t)
	ctx := context.Background()
	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	for i, v := range []int64{5, 2, 9, 4} {
		insertEvent(t, pool, "proj_a", "e"+string(rune('0'+i)), "cust-1", "m", v, base.Add(time.Duration(i+1)*time.Hour))
	}
	p := AggregateParams{ProjectID: "proj_a", CustomerID: "cust-1", MetricKey: "m", PeriodStart: base, PeriodEnd: base.AddDate(0, 1, 0)}

	cases := map[Type]string{Sum: "20", Count: "4", Max: "9", Min: "2", Last: "4"}
	for typ, want := range cases {
		t.Run(string(typ), func(t *testing.T) {
			res, err := NewSQL(typ, pool).Aggregate(ctx, p)
			require.NoError(t, err)
			require.True(t, decimal.RequireFromString(want).Equal(res.Value), "got %s", res.Value)
			require.EqualValues(t, 4, res.EventCount)
		})
	}
}

// TestAggregateIsScopedToProject: the same customer id and metric key in two
// projects are two different customers. Exact usage, verification and pricing
// all aggregate through this function.
func TestAggregateIsScopedToProject(t *testing.T) {
	pool := startPostgres(t)
	ctx := context.Background()
	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	insertEvent(t, pool, "proj_a", "e1", "cust-1", "m", 7, base.Add(time.Hour))
	insertEvent(t, pool, "proj_b", "e1", "cust-1", "m", 100, base.Add(2*time.Hour))

	for _, typ := range []Type{Sum, Last} {
		res, err := NewSQL(typ, pool).Aggregate(ctx, AggregateParams{
			ProjectID: "proj_a", CustomerID: "cust-1", MetricKey: "m", PeriodStart: base, PeriodEnd: base.AddDate(0, 1, 0),
		})
		require.NoError(t, err)
		require.True(t, decimal.NewFromInt(7).Equal(res.Value), "%s: got %s, events of another project counted", typ, res.Value)
		require.EqualValues(t, 1, res.EventCount)
	}
}
