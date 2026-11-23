package events

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time { return c.t }

func TestPolicyCache(t *testing.T) {
	ctx := context.Background()

	t.Run("loads once per TTL", func(t *testing.T) {
		var loads atomic.Int32
		clock := &fakeClock{t: testNow}
		c := newPolicyCache(5*time.Second, clock.now, func(context.Context, string, string) (metricPolicy, error) {
			loads.Add(1)
			return metricPolicy{lateEventPolicy: config.LateEventReject}, nil
		})
		for i := 0; i < 100; i++ {
			p, err := c.get(ctx, "p", "m")
			require.NoError(t, err)
			assert.Equal(t, config.LateEventReject, p.lateEventPolicy)
		}
		assert.EqualValues(t, 1, loads.Load())

		clock.t = clock.t.Add(6 * time.Second)
		_, err := c.get(ctx, "p", "m")
		require.NoError(t, err)
		assert.EqualValues(t, 2, loads.Load(), "reloaded after the TTL")
	})

	t.Run("keys by project and metric", func(t *testing.T) {
		var loads atomic.Int32
		c := newPolicyCache(time.Minute, (&fakeClock{t: testNow}).now, func(context.Context, string, string) (metricPolicy, error) {
			loads.Add(1)
			return metricPolicy{}, nil
		})
		for _, k := range [][2]string{{"p1", "m"}, {"p2", "m"}, {"p1", "n"}, {"p1", "m"}} {
			_, _ = c.get(ctx, k[0], k[1])
		}
		assert.EqualValues(t, 3, loads.Load())
	})

	t.Run("an unregistered metric gets the defaults and is cached", func(t *testing.T) {
		var loads atomic.Int32
		c := newPolicyCache(time.Minute, (&fakeClock{t: testNow}).now, func(context.Context, string, string) (metricPolicy, error) {
			loads.Add(1)
			return metricPolicy{}, pgx.ErrNoRows
		})
		for i := 0; i < 3; i++ {
			p, err := c.get(ctx, "p", "unregistered")
			require.NoError(t, err)
			assert.Equal(t, config.DefaultLateEventPolicy, p.lateEventPolicy)
			assert.Equal(t, config.DefaultClockSkewToleranceSeconds, p.clockSkewSeconds)
		}
		assert.EqualValues(t, 1, loads.Load())
	})

	t.Run("a database error is returned and never cached", func(t *testing.T) {
		boom := errors.New("connection reset")
		var fail atomic.Bool
		fail.Store(true)
		c := newPolicyCache(time.Minute, (&fakeClock{t: testNow}).now, func(context.Context, string, string) (metricPolicy, error) {
			if fail.Load() {
				return metricPolicy{}, boom
			}
			return metricPolicy{lateEventPolicy: config.LateEventQuarantine}, nil
		})
		_, err := c.get(ctx, "p", "m")
		assert.ErrorIs(t, err, boom, "a blip must not silently apply the default policy")

		fail.Store(false)
		p, err := c.get(ctx, "p", "m")
		require.NoError(t, err)
		assert.Equal(t, config.LateEventQuarantine, p.lateEventPolicy)
	})

	t.Run("a zero TTL disables caching", func(t *testing.T) {
		var loads atomic.Int32
		c := newPolicyCache(0, (&fakeClock{t: testNow}).now, func(context.Context, string, string) (metricPolicy, error) {
			loads.Add(1)
			return metricPolicy{}, nil
		})
		_, _ = c.get(ctx, "p", "m")
		_, _ = c.get(ctx, "p", "m")
		assert.EqualValues(t, 2, loads.Load())
	})
}
