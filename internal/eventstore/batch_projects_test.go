package eventstore

import (
	"context"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

// TestWriteBatchKeepsProjectsApart: a group commit batches requests of many
// projects, and a customer id and metric key are unique only inside a project.
// Two projects that use the same customer id and metric in one batch must get
// one aggregate row each, with their own value.
func TestWriteBatchKeepsProjectsApart(t *testing.T) {
	pool := startPostgresContainer(t, "postgres:16-alpine")
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	mk := func(project, id string, v int64) domain.Event {
		return domain.Event{
			Seq: project + "-" + id, ID: id, Source: "/ingest/rest", SpecVersion: "1.0",
			Type: "shared_metric", Subject: "cust-shared", Time: now, ReceivedAt: now, ProjectID: project,
			PayloadHash: "00000000000000000000000000000001",
			Data:        domain.EventData{Value: decimal.NewFromInt(v)},
		}
	}
	evts := []domain.Event{mk("proj_x", "e1", 7), mk("proj_y", "e1", 100), mk("proj_x", "e2", 3)}

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	res, err := writeBatch(ctx, tx, evts, WriteLive)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))
	require.Equal(t, 3, res.Inserted)

	rows, err := pool.Query(ctx, `SELECT project_id, agg_value::text, event_count FROM usage_aggregates
		WHERE customer_id = 'cust-shared' AND metric_key = 'shared_metric' ORDER BY project_id`)
	require.NoError(t, err)
	defer rows.Close()
	got := map[string][2]string{}
	for rows.Next() {
		var p, v string
		var n int64
		require.NoError(t, rows.Scan(&p, &v, &n))
		got[p] = [2]string{decimal.RequireFromString(v).String(), decimal.NewFromInt(n).String()}
	}
	require.NoError(t, rows.Err())
	require.Equal(t, map[string][2]string{"proj_x": {"10", "2"}, "proj_y": {"100", "1"}}, got)
}
