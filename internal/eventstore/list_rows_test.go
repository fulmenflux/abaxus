package eventstore

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestListEventsKeepsEveryRow: a stored event without a subscription (NULL,
// as rows written before subscription_id was always set, or by hand) used to
// fail its scan and vanish from every page without an error.
func TestListEventsKeepsEveryRow(t *testing.T) {
	pool := startPostgresContainer(t, "postgres:16-alpine")
	ctx := context.Background()
	at := time.Date(2026, 11, 3, 10, 0, 0, 0, time.UTC)
	_, err := pool.Exec(ctx, `
		INSERT INTO events (seq, id, source, type, subject, subscription_id, value, event_time, project_id) VALUES
		  ('s1', 'e1', '/t', 'm', 'c', 'sub_1', 1, $1, 'proj_default'),
		  ('s2', 'e2', '/t', 'm', 'c', NULL,    2, $1, 'proj_default'),
		  ('s3', 'e3', '/t', 'm', 'c', '',      3, $1, 'proj_default')`, at)
	require.NoError(t, err)

	for name, store := range map[string]EventStore{"postgres": NewPostgres(pool), "timescale-code": NewTimescale(pool)} {
		t.Run(name, func(t *testing.T) {
			evts, err := store.ListEvents(ctx, ListFilter{CustomerID: "c", ProjectID: "proj_default", Limit: 10})
			require.NoError(t, err)
			require.Len(t, evts, 3)
			require.Equal(t, []string{"e1", "e2", "e3"}, []string{evts[0].ID, evts[1].ID, evts[2].ID})
			require.Equal(t, "", evts[1].Data.SubscriptionID)
		})
	}
}
