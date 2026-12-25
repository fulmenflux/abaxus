package middleware

import (
	"sync"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
)

const (
	// keyCacheMax bounds each of the two maps. A map that reaches it is
	// emptied, which costs one database read per key afterwards and keeps
	// memory bounded under a flood of distinct invalid keys.
	keyCacheMax = 10_000
	// negativeKeyTTL caps how long an unknown or inactive key is remembered,
	// so a flood of bad keys does not become a flood of queries, while a key
	// activated in the database is accepted within a second.
	negativeKeyTTL = time.Second
)

// keyCache remembers resolved API keys for a short time, so an authenticated
// request does not cost a database read (audit R-01). It is keyed by the
// SHA-256 of the token, never the token itself.
//
// Keys cannot be revoked or changed through the API; an operator deactivates
// one in the database. Every instance then refuses it within the time to live
// (security.api_key_cache_seconds), which is why it is kept at seconds.
//
// Entries are shared between requests and must not be modified.
type keyCache struct {
	ttl time.Duration
	neg time.Duration
	now func() time.Time

	mu    sync.RWMutex
	known map[string]keyEntry  // active keys
	bad   map[string]time.Time // unknown or inactive keys, until when
}

type keyEntry struct {
	key   *domain.APIKey
	until time.Time
}

// newKeyCache returns nil when ttl is not positive: the cache is disabled.
func newKeyCache(ttl time.Duration, now func() time.Time) *keyCache {
	if ttl <= 0 {
		return nil
	}
	return &keyCache{
		ttl: ttl, neg: min(ttl, negativeKeyTTL), now: now,
		known: make(map[string]keyEntry), bad: make(map[string]time.Time),
	}
}

// get reports a cached decision: the key and true for an active key, nil and
// true for a key known to be invalid, and false when the database must be
// asked.
func (c *keyCache) get(hash string) (*domain.APIKey, bool) {
	if c == nil {
		return nil, false
	}
	now := c.now()
	c.mu.RLock()
	defer c.mu.RUnlock()
	if e, ok := c.known[hash]; ok && now.Before(e.until) {
		return e.key, true
	}
	if until, ok := c.bad[hash]; ok && now.Before(until) {
		return nil, true
	}
	return nil, false
}

// putKey remembers an active key.
func (c *keyCache) putKey(hash string, key *domain.APIKey) {
	if c == nil {
		return
	}
	until := c.now().Add(c.ttl)
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.known) >= keyCacheMax {
		clear(c.known)
	}
	delete(c.bad, hash)
	c.known[hash] = keyEntry{key: key, until: until}
}

// putBad remembers that a hash matched no active key.
func (c *keyCache) putBad(hash string) {
	if c == nil {
		return
	}
	until := c.now().Add(c.neg)
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.bad) >= keyCacheMax {
		clear(c.bad)
	}
	delete(c.known, hash)
	c.bad[hash] = until
}
