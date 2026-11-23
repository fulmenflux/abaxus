package events

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/jackc/pgx/v5"
)

// metricPolicy is the per-metric ingest behaviour (ADR-002, ADR-006).
type metricPolicy struct {
	clockSkewSeconds int
	lateEventPolicy  string
	kind             string
}

type policyKey struct{ project, metric string }

type policyEntry struct {
	p       metricPolicy
	expires time.Time
}

// policyCache keeps metric policies in memory for a short time. Without it the
// ingest path runs one metrics query per event; with it a hot metric costs one
// query per TTL. Cost: a policy change can take up to ttl to reach a replica
// that already cached the old one, which is documented behaviour.
//
// An unregistered metric is cached too (as the configured defaults), since
// registration is optional at ingest time. Any other lookup error is returned
// and never cached, so a database blip cannot apply the wrong policy.
type policyCache struct {
	ttl  time.Duration
	now  func() time.Time
	load func(ctx context.Context, project, metric string) (metricPolicy, error)

	mu sync.RWMutex
	m  map[policyKey]policyEntry
}

func newPolicyCache(ttl time.Duration, now func() time.Time, load func(ctx context.Context, project, metric string) (metricPolicy, error)) *policyCache {
	return &policyCache{ttl: ttl, now: now, load: load, m: make(map[policyKey]policyEntry)}
}

func (c *policyCache) get(ctx context.Context, project, metric string) (metricPolicy, error) {
	k := policyKey{project, metric}
	now := c.now()
	if c.ttl > 0 {
		c.mu.RLock()
		e, ok := c.m[k]
		c.mu.RUnlock()
		if ok && now.Before(e.expires) {
			return e.p, nil
		}
	}

	p, err := c.load(ctx, project, metric)
	if err != nil {
		if !errors.Is(err, pgx.ErrNoRows) {
			return metricPolicy{}, err
		}
		p = metricPolicy{
			clockSkewSeconds: config.DefaultClockSkewToleranceSeconds,
			lateEventPolicy:  config.DefaultLateEventPolicy,
			kind:             config.DefaultMetricKind,
		}
	}
	if c.ttl > 0 {
		c.mu.Lock()
		c.m[k] = policyEntry{p: p, expires: now.Add(c.ttl)}
		c.mu.Unlock()
	}
	return p, nil
}
