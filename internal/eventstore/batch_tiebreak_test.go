package eventstore

import (
	"context"
	"encoding/hex"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

// TestWriteBatchFirstOccurrenceWins pins which of two events with the same
// identity inside one batch is stored. The Go side reports the first one by
// input order as new and the second as a conflict; the stored key (payload
// hash) and the stored event must be that same first one, whatever order the
// database happens to process equal keys in.
func TestWriteBatchFirstOccurrenceWins(t *testing.T) {
	pool := startPostgresContainer(t, "postgres:16-alpine")
	ctx := context.Background()
	const project = "proj_tiebreak"
	now := time.Now().UTC().Truncate(time.Second)

	rng := rand.New(rand.NewSource(1))
	const pairs = 400
	var evts []domain.Event
	firstValue := make(map[string]string, pairs)
	firstHash := make(map[string]string, pairs)
	for i := range pairs {
		id := fmt.Sprintf("evt-%d", i)
		mk := func(variant int) domain.Event {
			return domain.Event{
				Seq: fmt.Sprintf("%s-%d", id, variant), ID: id, Source: "/ingest/rest", SpecVersion: "1.0",
				Type: "tiebreak_metric", Subject: "cust-a", Time: now, ReceivedAt: now, ProjectID: project,
				PayloadHash: fmt.Sprintf("%032x", i*2+variant),
				Data:        domain.EventData{Value: decimal.NewFromInt(int64(i*2 + variant))},
			}
		}
		a, b := mk(0), mk(1)
		if rng.Intn(2) == 1 {
			a, b = b, a
		}
		firstValue[id], firstHash[id] = a.Data.Value.String(), a.PayloadHash
		evts = append(evts, a, b)
	}
	// Spread the pairs apart so equal keys are not adjacent in the input.
	rng.Shuffle(len(evts), func(i, j int) { evts[i], evts[j] = evts[j], evts[i] })
	seen := map[string]bool{}
	for _, e := range evts {
		if !seen[e.ID] {
			seen[e.ID] = true
			firstValue[e.ID], firstHash[e.ID] = e.Data.Value.String(), e.PayloadHash
		}
	}

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	res, err := writeBatch(ctx, tx, evts, WriteLive)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))
	require.Equal(t, pairs, res.Inserted)
	require.Len(t, res.Conflicts, pairs)

	rows, err := pool.Query(ctx, `
		SELECT e.id, e.value::text, k.payload_hash
		FROM events e
		JOIN idempotency_keys k ON k.project_id = e.project_id AND k.event_id = e.id
		WHERE e.project_id = $1`, project)
	require.NoError(t, err)
	defer rows.Close()
	n := 0
	for rows.Next() {
		var id, value string
		var ph []byte
		require.NoError(t, rows.Scan(&id, &value, &ph))
		v, err := decimal.NewFromString(value)
		require.NoError(t, err)
		require.Equal(t, firstValue[id], v.String(), "stored event of %s is not the first occurrence", id)
		require.Equal(t, firstHash[id], hex.EncodeToString(ph), "stored key of %s is not the first occurrence", id)
		n++
	}
	require.NoError(t, rows.Err())
	require.Equal(t, pairs, n)
}
