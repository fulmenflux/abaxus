package events

import (
	"context"
	"sync"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
)

// CapCode is the error code of an event refused by a hard cap.
const CapCode = "BUDGET_CAP_REACHED"

// CapState is a hard-cap budget with this month's usage.
type CapState struct {
	Limit       decimal.Decimal
	Usage       decimal.Decimal
	Aggregation string
}

type capKey struct{ project, customer, metric string }

type capEntry struct {
	st      CapState
	found   bool
	expires time.Time
}

// capCache lets ingest refuse events past a hard cap without a query per event.
//
// It keeps each cap and its usage for a short time and adds what this replica
// accepts to the cached usage, so one replica holds the line within a batch
// and between refreshes. Replicas do not see each other's events until the
// entry expires, so with N replicas a cap can be overshot by what the others
// accept in one TTL. Only sum and count metrics are enforced: for the others
// an event does not simply add to the total.
type capCache struct {
	ttl  time.Duration
	now  func() time.Time
	load func(ctx context.Context, project, customer, metric string, period time.Time) (CapState, bool, error)

	mu sync.Mutex
	m  map[capKey]*capEntry
}

func newCapCache(ttl time.Duration, now func() time.Time, load func(context.Context, string, string, string, time.Time) (CapState, bool, error)) *capCache {
	return &capCache{ttl: ttl, now: now, load: load, m: map[capKey]*capEntry{}}
}

// admit reports whether the event may be counted. It is true when no hard cap
// applies. An accepted event is added to the cached usage.
func (c *capCache) admit(ctx context.Context, evt *domain.Event) (bool, CapState, error) {
	k := capKey{evt.ProjectID, evt.Subject, evt.Type}
	now := c.now()

	c.mu.Lock()
	e, ok := c.m[k]
	c.mu.Unlock()
	if !ok || !now.Before(e.expires) {
		start := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
		st, found, err := c.load(ctx, k.project, k.customer, k.metric, start)
		if err != nil {
			return true, CapState{}, err // fail open: a database blip must not stop billing data arriving
		}
		e = &capEntry{st: st, found: found, expires: now.Add(c.ttl)}
		c.mu.Lock()
		c.m[k] = e
		c.mu.Unlock()
	}
	if !e.found {
		return true, CapState{}, nil
	}

	var delta decimal.Decimal
	switch e.st.Aggregation {
	case "sum":
		delta = evt.Data.Value
	case "count":
		delta = decimal.NewFromInt(1)
	default:
		return true, e.st, nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if e.st.Usage.Add(delta).GreaterThan(e.st.Limit) {
		return false, e.st, nil
	}
	e.st.Usage = e.st.Usage.Add(delta)
	return true, e.st, nil
}
