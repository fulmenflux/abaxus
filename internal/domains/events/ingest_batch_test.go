package events

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

// capRepo answers the reads ingest makes: hard caps, already-stored keys and
// metric policies, counting the calls.
type capRepo struct {
	EventRepository // unused methods panic

	limit      decimal.Decimal
	stored     map[string]bool // event ids already stored
	lookupErr  error
	lookups    atomic.Int32
	lookupRefs atomic.Int32
	capLoads   atomic.Int32
}

func (r *capRepo) LookupKeys(_ context.Context, refs []eventstore.KeyRef) (map[eventstore.KeyRef]eventstore.KeyInfo, error) {
	r.lookups.Add(1)
	r.lookupRefs.Add(int32(len(refs)))
	if r.lookupErr != nil {
		return nil, r.lookupErr
	}
	out := map[eventstore.KeyRef]eventstore.KeyInfo{}
	for _, ref := range refs {
		if r.stored[ref.ID] {
			out[ref] = eventstore.KeyInfo{EventID: ref.ID}
		}
	}
	return out, nil
}

func (r *capRepo) HardCap(context.Context, string, string, string, time.Time) (CapState, bool, error) {
	r.capLoads.Add(1)
	return CapState{Limit: r.limit, Aggregation: "sum"}, true, nil
}

func cappedService(repo *capRepo, log *fakeLog, policyLoads *atomic.Int32) *eventService {
	now := func() time.Time { return testNow }
	return &eventService{
		repo:    repo,
		metrics: testMetrics(),
		policies: newPolicyCache(0, now, func(context.Context, string, string) (metricPolicy, error) {
			policyLoads.Add(1) // TTL 0: the shared cache loads on every call
			return metricPolicy{}, nil
		}),
		caps: newCapCache(time.Minute, now, repo.HardCap),
		sink: newLogSink(log),
		now:  now,
	}
}

func batchOf(n int, typ func(i int) string) []domain.EventInput {
	ins := make([]domain.EventInput, n)
	for i := range ins {
		ins[i] = input(func(in *domain.EventInput) {
			in.ID = fmt.Sprintf("e%02d", i)
			in.Type = typ(i)
			in.Time = testNow.Format(time.RFC3339)
		})
	}
	return ins
}

func TestIngestManyCappedBatch(t *testing.T) {
	t.Run("one lookup for every refused event, stored retries pass, order kept", func(t *testing.T) {
		repo := &capRepo{limit: decimal.NewFromInt(5), stored: map[string]bool{"e06": true, "e09": true}}
		log := &fakeLog{}
		var loads atomic.Int32
		svc := cappedService(repo, log, &loads)

		res := svc.ingestMany(context.Background(), batchOf(12, func(int) string { return "api_calls" }))

		for i, r := range res {
			switch {
			case i < 5:
				require.Nil(t, r.err, "e%02d under the cap", i)
			case i == 6 || i == 9:
				require.Nil(t, r.err, "e%02d is already stored: not refused", i)
			default:
				require.NotNil(t, r.err, "e%02d over the cap", i)
				require.Equal(t, CapCode, r.err.Code)
			}
		}
		require.EqualValues(t, 1, repo.lookups.Load(), "one lookup for the batch")
		require.EqualValues(t, 7, repo.lookupRefs.Load(), "e05 to e11")
		require.EqualValues(t, 1, repo.capLoads.Load())

		var got []string
		for _, e := range log.got {
			got = append(got, e.ID)
		}
		require.Equal(t, []string{"e00", "e01", "e02", "e03", "e04", "e06", "e09"}, got, "input order")
	})

	t.Run("a failed lookup refuses every capped event", func(t *testing.T) {
		repo := &capRepo{limit: decimal.NewFromInt(2), stored: map[string]bool{"e03": true}, lookupErr: errors.New("db down")}
		log := &fakeLog{}
		var loads atomic.Int32
		res := cappedService(repo, log, &loads).ingestMany(context.Background(), batchOf(5, func(int) string { return "api_calls" }))
		for i, r := range res {
			if i < 2 {
				require.Nil(t, r.err)
				continue
			}
			require.NotNil(t, r.err, "e%02d", i)
			require.Equal(t, CapCode, r.err.Code)
		}
		require.Len(t, log.got, 2)
	})

	t.Run("no lookup when nothing is capped", func(t *testing.T) {
		repo := &capRepo{limit: decimal.NewFromInt(1000)}
		var loads atomic.Int32
		cappedService(repo, &fakeLog{}, &loads).ingestMany(context.Background(), batchOf(10, func(int) string { return "api_calls" }))
		require.Zero(t, repo.lookups.Load())
	})
}

func TestIngestManyReadsEachPolicyOncePerBatch(t *testing.T) {
	repo := &capRepo{limit: decimal.NewFromInt(1 << 30)}
	var loads atomic.Int32
	svc := cappedService(repo, &fakeLog{}, &loads)
	types := []string{"a", "b", "c"}
	svc.ingestMany(context.Background(), batchOf(300, func(i int) string { return types[i%3] }))
	require.EqualValues(t, 3, loads.Load(), "one read per metric type, not per event")
}

func TestCapCacheIsBounded(t *testing.T) {
	clk := &fakeClock{t: testNow}
	c := newCapCache(time.Minute, clk.now, func(context.Context, string, string, string, time.Time) (CapState, bool, error) {
		return CapState{}, false, nil // customers without a cap are cached too
	})
	for i := 0; i < capCacheMax+10; i++ {
		e := domain.Event{ProjectID: "p", Subject: fmt.Sprintf("c%d", i), Type: "m"}
		ok, _, err := c.admit(context.Background(), &e)
		require.NoError(t, err)
		require.True(t, ok)
	}
	require.LessOrEqual(t, len(c.m), capCacheMax)

	// Expired entries go first.
	clk.t = clk.t.Add(2 * time.Minute)
	e := domain.Event{ProjectID: "p", Subject: "fresh", Type: "m"}
	for len(c.m) < capCacheMax {
		c.m[capKey{"p", fmt.Sprintf("old%d", len(c.m)), "m"}] = &capEntry{expires: testNow}
	}
	_, _, err := c.admit(context.Background(), &e)
	require.NoError(t, err)
	require.Len(t, c.m, 1, "every expired entry was removed")
}
