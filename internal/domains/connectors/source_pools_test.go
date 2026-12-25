package connectors

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func TestSourcePoolsReuseAndEvict(t *testing.T) {
	now := time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC)
	p := &sourcePools{pg: map[string]*pgSourcePool{}, my: map[string]*mySourcePool{}, now: func() time.Time { return now }}
	const a, b = "postgres://u:p@127.0.0.1:1/a", "postgres://u:p@127.0.0.1:1/b"

	first, err := p.postgres(a)
	require.NoError(t, err, "creating a pool does not connect")
	again, err := p.postgres(a)
	require.NoError(t, err)
	require.Same(t, first, again, "one pool per connection string")
	require.EqualValues(t, sourcePoolConns, first.Config().MaxConns)

	now = now.Add(sourcePoolIdle - time.Second)
	_, err = p.postgres(b)
	require.NoError(t, err)
	require.Len(t, p.pg, 2, "a is not idle long enough to be closed")

	now = now.Add(2 * time.Second) // a idle past the limit; b used a second ago
	_, err = p.postgres(b)
	require.NoError(t, err)
	require.Len(t, p.pg, 1)
	require.NotContains(t, p.pg, a)
	requireClosed(t, first)

	fresh, err := p.postgres(a)
	require.NoError(t, err)
	require.NotSame(t, first, fresh, "an evicted pool is replaced, not reused")

	_, err = p.postgres("not a url ://")
	require.Error(t, err)
	_, err = p.mysql("mysql://u:p@127.0.0.1:1/db")
	require.NoError(t, err, "opening a database handle does not connect")
	require.Len(t, p.my, 1)
}

func requireClosed(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := pool.Acquire(ctx)
	require.ErrorContains(t, err, "closed pool")
}
