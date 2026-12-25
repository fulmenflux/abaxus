package events

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/observability"
	"github.com/stretchr/testify/require"
)

// testMetrics registers the collectors once per test binary (NewMetrics
// registers them globally).
var testMetrics = sync.OnceValue(observability.NewMetrics)

// Events of one batch carry the same time here, so seq is the only thing that
// orders them (aggregation "last" breaks ties with seq DESC, cursor paging
// orders by seq). It must follow the input order, for every batch, while other
// batches take ids at the same time.
func TestIngestManySeqFollowsInputOrder(t *testing.T) {
	now := func() time.Time { return testNow }
	log := &fakeLog{}
	svc := &eventService{
		policies: newPolicyCache(time.Minute, now, func(context.Context, string, string) (metricPolicy, error) {
			return metricPolicy{}, nil
		}),
		sink:    newLogSink(log),
		now:     now,
		metrics: testMetrics(),
	}

	const batches, perBatch = 16, 500
	done := make(chan []domain.EventInput, batches)
	for b := 0; b < batches; b++ {
		go func(b int) {
			ins := make([]domain.EventInput, perBatch)
			for i := range ins {
				ins[i] = input(func(in *domain.EventInput) {
					in.ID = fmt.Sprintf("b%d-%04d", b, i)
					in.Time = testNow.Format(time.RFC3339)
				})
			}
			for i, r := range svc.ingestMany(context.Background(), ins) {
				require.Nil(t, r.err, "event %d", i)
			}
			done <- ins
		}(b)
	}
	for b := 0; b < batches; b++ {
		<-done
	}

	byBatch := map[string][]domain.Event{}
	seen := map[string]bool{}
	for _, e := range log.got {
		require.False(t, seen[e.Seq], "seq %s given twice", e.Seq)
		seen[e.Seq] = true
		byBatch[e.ID[:len(e.ID)-5]] = append(byBatch[e.ID[:len(e.ID)-5]], e)
	}
	require.Len(t, byBatch, batches)
	for name, evts := range byBatch {
		require.Len(t, evts, perBatch, name)
		for i := 1; i < len(evts); i++ {
			require.Less(t, evts[i-1].ID, evts[i].ID, "%s published in input order", name)
			require.Less(t, evts[i-1].Seq, evts[i].Seq, "%s: seq of %s not after %s", name, evts[i].ID, evts[i-1].ID)
		}
	}
}
