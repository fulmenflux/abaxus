package pgq

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/abaxus/abaxus-api/internal/observability"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

type depthStore struct {
	eventstore.EventStore // unused methods panic
	depth                 atomic.Int64
	calls                 atomic.Int32
}

func (s *depthStore) QueueDepth(context.Context) int64 {
	s.calls.Add(1)
	return s.depth.Load()
}

// The gauge is set at start and then once per interval, by one goroutine.
func TestSampleQueueDepth(t *testing.T) {
	store := &depthStore{}
	store.depth.Store(42)
	gauge := prometheus.NewGauge(prometheus.GaugeOpts{Name: "test_queue_depth"})
	w := &Worker{store: store, metrics: &observability.Metrics{QueueDepth: gauge}}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { w.SampleQueueDepth(ctx, 20*time.Millisecond); close(done) }()

	require.Eventually(t, func() bool { return testutil.ToFloat64(gauge) == 42 }, time.Second, 5*time.Millisecond)
	store.depth.Store(7)
	require.Eventually(t, func() bool { return testutil.ToFloat64(gauge) == 7 }, time.Second, 5*time.Millisecond)

	time.Sleep(200 * time.Millisecond)
	cancel()
	<-done
	calls := store.calls.Load()
	require.LessOrEqual(t, calls, int32(15), "about one count per interval, not per worker pass")
}
