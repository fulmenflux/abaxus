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
	"net/http"
	"time"

	"github.com/abaxus/abaxus-api/internal/migrations"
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
