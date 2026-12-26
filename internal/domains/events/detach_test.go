package events

import (
	"runtime"
	"strings"
	"testing"

	"github.com/abaxus/abaxus-api/internal/domain"
	gojson "github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

func TestDetachInputKeepsValues(t *testing.T) {
	cases := []domain.EventInput{
		{},
		{ID: "e1"},
		{ID: "e1", Source: "svc", SpecVersion: "1.0", Type: "api_calls", Subject: "c", Time: "2026-12-20T10:00:00Z",
			Data: domain.EventData{SubscriptionID: "sub_1"}},
		{Type: "t", Data: domain.EventData{SubscriptionID: "only-sub"}},
		{ID: "é😀", Subject: strings.Repeat("s", 300)},
	}
	for _, in := range cases {
		got := in
		detachInput(&got)
		require.Equal(t, in, got)
	}
}

// After detaching, a string kept from a decoded batch (the metric type, held
// by the policy cache and a Prometheus label) must not keep the request body
// alive. Without detaching it does: goccy strings point into its copy of the
// body.
func TestDetachInputsReleasesTheBody(t *testing.T) {
	retained := func(detach bool) uint64 {
		const pad = 8 << 20
		body := []byte(`{"events":[{"id":"e1","type":"api_calls","subject":"c","data":{"value":1}}],"pad":"` +
			strings.Repeat("x", pad) + `"}`)
		var batch domain.BatchEventInput
		require.NoError(t, gojson.UnmarshalNoEscape(body, &batch))
		if detach {
			detachInputs(batch.Events)
		}
		kept := batch.Events[0].Type
		batch = domain.BatchEventInput{}
		runtime.KeepAlive(body)
		body = nil //nolint:ineffassign,wastedassign // drop the last reference before measuring
		var m runtime.MemStats
		// Two collections: the first moves sync.Pool contents (the decoder
		// pools buffers that can hold a copy of the body) to the victim cache,
		// the second frees them. With one, a pooled copy of an earlier body
		// was counted as retained by the kept string about one run in ten.
		runtime.GC()
		runtime.GC()
		runtime.ReadMemStats(&m)
		require.Equal(t, "api_calls", kept) // kept is live across the measurement
		return m.HeapAlloc
	}
	base := retained(true)
	leaky := retained(false)
	// Sanity check of the test itself: without detaching, the 8 MiB body copy
	// stays reachable through the kept string.
	if leaky < base+4<<20 {
		t.Skipf("goccy no longer aliases strings into the body (heap %d vs %d); detaching is then only a copy", leaky, base)
	}
	require.Less(t, retained(true), base+1<<20, "a kept string still holds the body")
}
