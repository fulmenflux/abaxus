package middleware

import (
	"fmt"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/stretchr/testify/require"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func TestKeyCache(t *testing.T) {
	start := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	key := &domain.APIKey{ID: "k1", ProjectID: "p1", Active: true}

	t.Run("disabled when the time to live is not positive", func(t *testing.T) {
		for _, ttl := range []time.Duration{0, -time.Second} {
			c := newKeyCache(ttl, time.Now)
			require.Nil(t, c)
			c.putKey("h", key) // nil receiver: no-ops
			c.putBad("h")
			_, ok := c.get("h")
			require.False(t, ok)
		}
	})

	t.Run("an active key is served until the time to live", func(t *testing.T) {
		clk := &clock{t: start}
		c := newKeyCache(5*time.Second, clk.now)
		_, ok := c.get("h")
		require.False(t, ok, "empty cache")
		c.putKey("h", key)
		clk.t = start.Add(4999 * time.Millisecond)
		got, ok := c.get("h")
		require.True(t, ok)
		require.Same(t, key, got)
		clk.t = start.Add(5 * time.Second)
		_, ok = c.get("h")
		require.False(t, ok, "expired: ask the database again")
	})

	t.Run("an invalid key is remembered for at most a second", func(t *testing.T) {
		clk := &clock{t: start}
		c := newKeyCache(5*time.Second, clk.now)
		c.putBad("h")
		got, ok := c.get("h")
		require.True(t, ok)
		require.Nil(t, got)
		clk.t = start.Add(time.Second)
		_, ok = c.get("h")
		require.False(t, ok)

		short := newKeyCache(200*time.Millisecond, clk.now)
		short.putBad("h")
		clk.t = clk.t.Add(200 * time.Millisecond)
		_, ok = short.get("h")
		require.False(t, ok, "never longer than the positive time to live")
	})

	t.Run("a new answer replaces the other kind", func(t *testing.T) {
		clk := &clock{t: start}
		c := newKeyCache(5*time.Second, clk.now)
		c.putBad("h")
		c.putKey("h", key)
		got, ok := c.get("h")
		require.True(t, ok)
		require.Same(t, key, got)
		c.putBad("h")
		got, ok = c.get("h")
		require.True(t, ok)
		require.Nil(t, got, "deactivated: the active entry is gone")
	})

	t.Run("each map is bounded", func(t *testing.T) {
		c := newKeyCache(time.Minute, (&clock{t: start}).now)
		for i := 0; i < 3*keyCacheMax; i++ {
			c.putBad(fmt.Sprintf("bad-%d", i))
			c.putKey(fmt.Sprintf("good-%d", i), key)
		}
		require.LessOrEqual(t, len(c.bad), keyCacheMax)
		require.LessOrEqual(t, len(c.known), keyCacheMax)
	})
}
