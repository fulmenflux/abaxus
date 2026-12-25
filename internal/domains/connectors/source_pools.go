package connectors

import (
	"context"
	"database/sql"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Connections to the databases SQL sources read from are kept between polls.
// A source polls every few seconds; opening a connection each time cost a TCP
// and authentication handshake (and TLS where configured) per poll, on both
// sides (audit R-11).
//
// One small pool per connection string. A pool unused for sourcePoolIdle is
// closed at the next lookup, so a deleted source or a changed connection
// string stops holding connections within that time. Each poll still runs in
// its own read-only transaction with its own statement timeout, and the
// user's query is wrapped in a subquery, so nothing it does outlives the
// transaction on a reused connection.
const (
	sourcePoolIdle     = 10 * time.Minute
	sourcePoolConns    = 2
	sourceConnIdleTime = 2 * time.Minute
)

type pgSourcePool struct {
	pool *pgxpool.Pool
	used time.Time
}

type mySourcePool struct {
	db   *sql.DB
	used time.Time
}

type sourcePools struct {
	mu  sync.Mutex
	pg  map[string]*pgSourcePool
	my  map[string]*mySourcePool
	now func() time.Time
}

var pools = &sourcePools{pg: map[string]*pgSourcePool{}, my: map[string]*mySourcePool{}, now: time.Now}

// evictLocked closes the pools unused for sourcePoolIdle. Close waits for
// connections in use, so it runs outside the lock.
func (p *sourcePools) evictLocked(now time.Time) (closers []func()) {
	for k, e := range p.pg {
		if now.Sub(e.used) > sourcePoolIdle {
			delete(p.pg, k)
			closers = append(closers, e.pool.Close)
		}
	}
	for k, e := range p.my {
		if now.Sub(e.used) > sourcePoolIdle {
			delete(p.my, k)
			db := e.db
			closers = append(closers, func() { _ = db.Close() })
		}
	}
	return closers
}

// postgres returns the pool for a PostgreSQL connection string. Creating a
// pool does not connect; a bad address fails at the first Begin.
func (p *sourcePools) postgres(dsn string) (*pgxpool.Pool, error) {
	p.mu.Lock()
	now := p.now()
	closers := p.evictLocked(now)
	e, ok := p.pg[dsn]
	if !ok {
		cfg, err := pgxpool.ParseConfig(dsn)
		if err != nil {
			p.mu.Unlock()
			runAll(closers)
			return nil, err
		}
		cfg.MaxConns, cfg.MinConns = sourcePoolConns, 0
		cfg.MaxConnIdleTime = sourceConnIdleTime
		pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
		if err != nil {
			p.mu.Unlock()
			runAll(closers)
			return nil, err
		}
		e = &pgSourcePool{pool: pool}
		p.pg[dsn] = e
	}
	e.used = now
	p.mu.Unlock()
	runAll(closers)
	return e.pool, nil
}

// mysql returns the database handle for a MySQL connection string.
func (p *sourcePools) mysql(dsn string) (*sql.DB, error) {
	p.mu.Lock()
	now := p.now()
	closers := p.evictLocked(now)
	e, ok := p.my[dsn]
	if !ok {
		cfg, err := mysqlConfig(dsn)
		if err != nil {
			p.mu.Unlock()
			runAll(closers)
			return nil, err
		}
		connector, err := mysql.NewConnector(cfg)
		if err != nil {
			p.mu.Unlock()
			runAll(closers)
			return nil, err
		}
		db := sql.OpenDB(connector)
		db.SetMaxOpenConns(sourcePoolConns)
		db.SetConnMaxIdleTime(sourceConnIdleTime)
		e = &mySourcePool{db: db}
		p.my[dsn] = e
	}
	e.used = now
	p.mu.Unlock()
	runAll(closers)
	return e.db, nil
}

func runAll(fs []func()) {
	for _, f := range fs {
		f()
	}
}
