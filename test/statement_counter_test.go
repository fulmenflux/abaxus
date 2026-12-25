package test

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// statementCounter is a pgx tracer that records every statement a pool runs
// with the rows it affected, so a test can assert how many round trips, and
// how many no-op writes, an operation costs.
type statementCounter struct {
	mu   sync.Mutex
	runs []statementRun
}

type statementRun struct {
	sql  string
	rows int64
}

type statementKey struct{}

func (c *statementCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	return context.WithValue(ctx, statementKey{}, d.SQL)
}

func (c *statementCounter) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryEndData) {
	sql, _ := ctx.Value(statementKey{}).(string)
	c.mu.Lock()
	c.runs = append(c.runs, statementRun{sql: strings.Join(strings.Fields(sql), " "), rows: d.CommandTag.RowsAffected()})
	c.mu.Unlock()
}

// reset forgets what was recorded so far.
func (c *statementCounter) reset() {
	c.mu.Lock()
	c.runs = nil
	c.mu.Unlock()
}

// matching returns the recorded statements whose text contains substr.
func (c *statementCounter) matching(substr string) []statementRun {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []statementRun
	for _, r := range c.runs {
		if strings.Contains(r.sql, substr) {
			out = append(out, r)
		}
	}
	return out
}

// countedPool opens a second pool on the same database as p, traced by the
// returned counter.
func countedPool(t *testing.T, p *pgxpool.Pool) (*pgxpool.Pool, *statementCounter) {
	t.Helper()
	cfg := p.Config().Copy()
	c := &statementCounter{}
	cfg.ConnConfig.Tracer = c
	cfg.MaxConns, cfg.MinConns = 4, 0
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool, c
}
