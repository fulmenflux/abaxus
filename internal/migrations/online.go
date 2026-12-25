package migrations

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Online index builds. The migration script runs as one implicit transaction,
// and PostgreSQL builds an index on a partitioned table only by locking every
// partition against writes for the whole build. Indexes on events are
// therefore built here, outside the script, without blocking ingest:
//
//  1. CREATE INDEX CONCURRENTLY on each partition (writes continue);
//  2. CREATE INDEX ... ON ONLY events, an invalid parent index (instant);
//  3. ALTER INDEX ... ATTACH PARTITION for each partition index (instant);
//     the parent becomes valid once every partition is attached, and new
//     partitions get the index automatically;
//  4. drop the index it replaces, with a short lock timeout: if ingest holds
//     the table, the old index stays until the next start.
//
// A session advisory lock lets one process build at a time; another skips and
// the next start finds the work done or resumes it. An index left INVALID by
// an interrupted concurrent build is dropped and rebuilt.

// eventsUsageIndex serves the exact-usage query (aggregation.Aggregate):
// WHERE subject AND type AND project_id AND event_time range, summing value.
// project_id before event_time lets the scan read only the project's rows
// when a customer id is reused across projects, and INCLUDE (value) makes it
// an index-only scan. Measured on 5M events, 50 projects sharing one customer
// id (knowledge/performance/benchmarks/10-events-usage-index): a month 199 to
// 25 ms, a day 22.6 to 0.8 ms; inserts +3 % time, +8 % WAL.
//
// It replaces idx_events_subject_type (subject, type, event_time). To go back:
// create that index the same way and drop this one.
var eventsUsageIndex = onlineIndex{
	table:    "events",
	name:     "idx_events_usage",
	suffix:   "_usage_idx",
	def:      "(subject, type, project_id, event_time) INCLUDE (value)",
	replaces: "idx_events_subject_type",
}

type onlineIndex struct {
	table    string // partitioned table
	name     string // parent index
	suffix   string // partition index name = partition name + suffix
	def      string // columns, as in CREATE INDEX ... ON t <def>
	replaces string // index dropped once this one is valid ("" for none)
}

// onlineIndexLock is the advisory lock key of the online builds.
const onlineIndexLock int64 = 0x616261787573_01 // "abaxus" + 1

// BuildIndexes runs the online index builds. It returns nil without doing
// anything when another process holds the build lock.
func BuildIndexes(ctx context.Context, pool *pgxpool.Pool) error {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()

	var locked bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, onlineIndexLock).Scan(&locked); err != nil {
		return err
	}
	if !locked {
		return nil
	}
	defer func() {
		_, _ = conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock($1)`, onlineIndexLock)
	}()
	return eventsUsageIndex.build(ctx, conn.Conn())
}

func (ix onlineIndex) build(ctx context.Context, c *pgx.Conn) error {
	valid, exists, err := indexState(ctx, c, ix.name)
	if err != nil {
		return err
	}
	if !exists || !valid {
		parts, err := partitions(ctx, c, ix.table)
		if err != nil {
			return err
		}
		for _, p := range parts {
			if err := ix.buildPartition(ctx, c, p); err != nil {
				return err
			}
		}
		if _, err := c.Exec(ctx, fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON ONLY %s %s`,
			ident(ix.name), ident(ix.table), ix.def)); err != nil {
			return fmt.Errorf("create %s: %w", ix.name, err)
		}
		// Partitions created since the list was read got the index from the
		// parent; attach what is not attached yet.
		if parts, err = partitions(ctx, c, ix.table); err != nil {
			return err
		}
		for _, p := range parts {
			if err := ix.attach(ctx, c, p); err != nil {
				return err
			}
		}
		if valid, _, err = indexState(ctx, c, ix.name); err != nil {
			return err
		}
		if !valid {
			return fmt.Errorf("%s is not valid after attaching every partition", ix.name)
		}
	}
	if ix.replaces == "" {
		return nil
	}
	// Dropping a partitioned index needs an exclusive lock on the table for a
	// moment. Do not queue behind long transactions (and make ingest queue
	// behind this): give up after a short wait and try at the next start.
	tx, err := c.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '3s'`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`DROP INDEX IF EXISTS %s`, ident(ix.replaces))); err != nil {
		return fmt.Errorf("drop %s (kept until the next start): %w", ix.replaces, err)
	}
	return tx.Commit(ctx)
}

// buildPartition builds the partition's index concurrently, first dropping one
// left invalid by an interrupted build.
func (ix onlineIndex) buildPartition(ctx context.Context, c *pgx.Conn, part string) error {
	name := partitionIndexName(part, ix.suffix)
	valid, exists, err := indexState(ctx, c, name)
	if err != nil {
		return err
	}
	if exists && valid {
		return nil
	}
	if exists {
		if _, err := c.Exec(ctx, fmt.Sprintf(`DROP INDEX CONCURRENTLY IF EXISTS %s`, ident(name))); err != nil {
			return fmt.Errorf("drop invalid %s: %w", name, err)
		}
	}
	if _, err := c.Exec(ctx, fmt.Sprintf(`CREATE INDEX CONCURRENTLY IF NOT EXISTS %s ON %s %s`,
		ident(name), ident(part), ix.def)); err != nil {
		return fmt.Errorf("create %s: %w", name, err)
	}
	return nil
}

// attach attaches the partition's index to the parent unless the partition
// already has an index attached to it (built by the parent for a partition
// created later, under another name).
func (ix onlineIndex) attach(ctx context.Context, c *pgx.Conn, part string) error {
	var attached bool
	if err := c.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM pg_inherits i
			JOIN pg_index x ON x.indexrelid = i.inhrelid
			WHERE i.inhparent = $1::regclass AND x.indrelid = $2::regclass)`,
		ix.name, part).Scan(&attached); err != nil {
		return err
	}
	if attached {
		return nil
	}
	name := partitionIndexName(part, ix.suffix)
	if err := ix.buildPartition(ctx, c, part); err != nil {
		return err
	}
	if _, err := c.Exec(ctx, fmt.Sprintf(`ALTER INDEX %s ATTACH PARTITION %s`, ident(ix.name), ident(name))); err != nil {
		return fmt.Errorf("attach %s: %w", name, err)
	}
	return nil
}

func indexState(ctx context.Context, c *pgx.Conn, name string) (valid, exists bool, err error) {
	err = c.QueryRow(ctx, `
		SELECT x.indisvalid FROM pg_index x
		JOIN pg_class i ON i.oid = x.indexrelid
		WHERE i.relname = $1 AND i.relnamespace = current_schema()::regnamespace`, name).Scan(&valid)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, false, nil
	}
	return valid, err == nil, err
}

func partitions(ctx context.Context, c *pgx.Conn, table string) ([]string, error) {
	rows, err := c.Query(ctx, `
		SELECT k.relname FROM pg_inherits i
		JOIN pg_class k ON k.oid = i.inhrelid
		WHERE i.inhparent = $1::regclass ORDER BY k.relname`, table)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// partitionIndexName keeps within PostgreSQL's 63-byte identifier limit.
func partitionIndexName(part, suffix string) string {
	if len(part)+len(suffix) > 63 {
		part = part[:63-len(suffix)]
	}
	return part + suffix
}

func ident(s string) string { return pgx.Identifier{s}.Sanitize() }
