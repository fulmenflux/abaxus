package test

// e2e_migrations_test.go — regression coverage for a critical bug found
// while implementing Phase 7 partitioning (ADR-008): migrations.Run executes
// its entire DDL script on every process startup (there is no schema-version
// table), so an unconditional DROP TABLE would silently wipe events and
// idempotency_keys on every restart, not just during the one-time
// pre-CloudEvents cutover. Both the DROP guard and the partitioning
// transition are now self-limiting (checked via information_schema /
// pg_partitioned_table) — this test proves a second Run() call, simulating
// a restart, does not lose data.

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func (s *E2ESuite) TestMigrationsRerunIsSafe() {
	t := s.T()

	type metricResp struct {
		Key string `json:"key"`
	}
	var m metricResp
	s.post("/v1/metrics", map[string]any{
		"key": "migration_rerun_metric", "display_name": "Migration Rerun Metric",
		"aggregation_type": "sum", "value_type": "decimal",
	}, &m)

	now := time.Now().UTC()
	custID := "cust_migration_rerun"
	req := s.jsonReq(http.MethodPost, "/v1/events", map[string]any{
		"id": "migration-rerun-evt-1", "type": "migration_rerun_metric", "subject": custID,
		"time": now.Format(time.RFC3339), "data": map[string]any{"value": "9"},
	})
	var ingestResp map[string]any
	status := s.do(req, &ingestResp)
	require.Equal(t, http.StatusAccepted, status)
	s.waitForEvents(custID, 1)

	var beforeCount int
	require.NoError(t, s.db.QueryRow(s.ctx, `SELECT COUNT(*) FROM events WHERE subject = $1`, custID).Scan(&beforeCount))
	require.Equal(t, 1, beforeCount)

	// Re-run the full migration script — simulates a process restart. Must
	// be a no-op for already-migrated schema and, critically, must not touch
	// existing rows.
	require.NoError(t, migrations.Run(s.ctx, s.db))
	require.NoError(t, migrations.Run(s.ctx, s.db)) // twice, for good measure

	var afterCount int
	require.NoError(t, s.db.QueryRow(s.ctx, `SELECT COUNT(*) FROM events WHERE subject = $1`, custID).Scan(&afterCount))
	assert.Equal(t, beforeCount, afterCount, "re-running migrations must not delete existing events")

	var eventID string
	require.NoError(t, s.db.QueryRow(s.ctx,
		`SELECT id FROM events WHERE subject = $1`, custID).Scan(&eventID))
	assert.Equal(t, "migration-rerun-evt-1", eventID, "the exact row must survive, not just the count")

	// events must still be partitioned after the re-run (not silently
	// reverted to a flat table).
	var isPartitioned bool
	require.NoError(t, s.db.QueryRow(s.ctx, `
		SELECT EXISTS (
			SELECT 1 FROM pg_partitioned_table pt
			JOIN pg_class c ON c.oid = pt.partrelid
			WHERE c.relname = 'events'
		)`).Scan(&isPartitioned))
	assert.True(t, isPartitioned, "events must remain a partitioned table across restarts")
}

// usage_aggregates keeps exactly one B-tree on (project_id, customer_id,
// metric_key, period_start): the primary key. The duplicate index is dropped
// on a database that has it (an upgrade) and never created again.
func (s *E2ESuite) TestUsageAggregatesHasNoDuplicateIndex() {
	t := s.T()
	indexes := func() []string {
		rows, err := s.db.Query(s.ctx, `SELECT indexname FROM pg_indexes WHERE tablename = 'usage_aggregates' ORDER BY indexname`)
		require.NoError(t, err)
		defer rows.Close()
		var names []string
		for rows.Next() {
			var n string
			require.NoError(t, rows.Scan(&n))
			names = append(names, n)
		}
		require.NoError(t, rows.Err())
		return names
	}
	assert.Equal(t, []string{"usage_aggregates_pkey"}, indexes())

	// An older database still has the index; the next start removes it.
	_, err := s.db.Exec(s.ctx, `CREATE INDEX idx_usage_agg_project ON usage_aggregates (project_id, customer_id, metric_key, period_start)`)
	require.NoError(t, err)
	require.NoError(t, migrations.Run(s.ctx, s.db))
	assert.Equal(t, []string{"usage_aggregates_pkey"}, indexes())

	var pk string
	require.NoError(t, s.db.QueryRow(s.ctx,
		`SELECT pg_get_indexdef('usage_aggregates_pkey'::regclass)`).Scan(&pk))
	assert.Contains(t, pk, "(project_id, customer_id, metric_key, period_start)")
}

// The exact-usage index on events is built online (migrations.BuildIndexes):
// on a fresh database it exists and is valid, and an upgraded database that
// still has idx_events_subject_type, with a partition index left invalid by
// an interrupted build, ends with the new index valid on every partition and
// the old one gone. The usage query reads it index-only.
func (s *E2ESuite) TestEventsUsageIndexIsBuiltOnline() {
	t := s.T()
	q := func(sql string, args ...any) {
		_, err := s.db.Exec(s.ctx, sql, args...)
		require.NoError(t, err)
	}
	state := func() (parentValid bool, partitions, attached int, oldExists bool) {
		require.NoError(t, s.db.QueryRow(s.ctx, `
			SELECT COALESCE((SELECT x.indisvalid FROM pg_index x JOIN pg_class c ON c.oid = x.indexrelid WHERE c.relname = 'idx_events_usage'), false),
			       (SELECT count(*) FROM pg_inherits WHERE inhparent = 'events'::regclass),
			       (SELECT count(*) FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhparent WHERE c.relname = 'idx_events_usage'),
			       EXISTS (SELECT 1 FROM pg_class WHERE relname = 'idx_events_subject_type')`).
			Scan(&parentValid, &partitions, &attached, &oldExists))
		return
	}

	valid, parts, attached, old := state()
	require.True(t, valid, "fresh database: index valid")
	require.Equal(t, parts, attached, "every partition attached")
	require.False(t, old)

	// Simulate a database from before the change, interrupted mid-build.
	q(`DROP INDEX idx_events_usage`)
	q(`CREATE INDEX idx_events_subject_type ON events (subject, type, event_time)`)
	var part string
	require.NoError(t, s.db.QueryRow(s.ctx,
		`SELECT k.relname FROM pg_inherits i JOIN pg_class k ON k.oid = i.inhrelid WHERE i.inhparent = 'events'::regclass ORDER BY 1 LIMIT 1`).Scan(&part))
	q(fmt.Sprintf(`CREATE INDEX %s ON %s (subject, type, project_id, event_time) INCLUDE (value)`, part+"_usage_idx", part))
	q(`UPDATE pg_index SET indisvalid = false WHERE indexrelid = $1::regclass`, part+"_usage_idx")

	// Another process holding the build lock: this one skips.
	conn, err := s.db.Acquire(s.ctx)
	require.NoError(t, err)
	_, err = conn.Exec(s.ctx, `SELECT pg_advisory_lock(x'61626178757301'::bigint)`)
	require.NoError(t, err)
	require.NoError(t, migrations.BuildIndexes(s.ctx, s.db))
	valid, _, _, old = state()
	require.False(t, valid, "skipped while locked")
	require.True(t, old)
	_, err = conn.Exec(s.ctx, `SELECT pg_advisory_unlock(x'61626178757301'::bigint)`)
	require.NoError(t, err)
	conn.Release()

	require.NoError(t, migrations.BuildIndexes(s.ctx, s.db))
	valid, parts, attached, old = state()
	assert.True(t, valid, "upgrade: index valid")
	assert.Equal(t, parts, attached, "every partition attached")
	assert.False(t, old, "old index dropped")
	require.NoError(t, migrations.BuildIndexes(s.ctx, s.db), "a second run has nothing to do")

	// The usage query uses it, index-only.
	q(`SET enable_seqscan = off`) // the suite's table is small; ask for the plan the index gives
	defer q(`RESET enable_seqscan`)
	rows, err := s.db.Query(s.ctx, `EXPLAIN SELECT COALESCE(SUM(value), 0), COUNT(*) FROM events
		WHERE subject = 'c' AND type = 't' AND event_time >= now() - interval '1 day' AND event_time < now() AND project_id = 'p'`)
	require.NoError(t, err)
	plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	assert.Contains(t, strings.Join(plan, "\n"), "Index Only Scan")
}
