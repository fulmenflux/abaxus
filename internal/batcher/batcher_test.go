package batcher

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBatcher_CoalescesConcurrentSubmissions(t *testing.T) {
	var flushes atomic.Int64
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once

	b := New(context.Background(), func(_ context.Context, subs []int) ([]int, error) {
		flushes.Add(1)
		once.Do(func() { close(started); <-release }) // hold the first flush so others pile up
		out := make([]int, len(subs))
		for i, s := range subs {
			out[i] = s * 2
		}
		return out, nil
	}, nil, Options{Flushers: 1})
	defer b.Close()

	const n = 50
	results := make([]int, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := b.Submit(context.Background(), i)
			assert.NoError(t, err)
			results[i] = r
		}()
		if i == 0 {
			<-started // first submission is now inside a blocked flush
		}
	}
	time.Sleep(50 * time.Millisecond) // let the rest queue
	close(release)
	wg.Wait()

	for i := 0; i < n; i++ {
		assert.Equal(t, i*2, results[i], "each caller gets its own result")
	}
	assert.Less(t, flushes.Load(), int64(n), "submissions were coalesced into fewer flushes")
}

func TestBatcher_IdleAddsNoBatching(t *testing.T) {
	var sizes []int
	var mu sync.Mutex
	b := New(context.Background(), func(_ context.Context, subs []int) ([]int, error) {
		mu.Lock()
		sizes = append(sizes, len(subs))
		mu.Unlock()
		return subs, nil
	}, nil, Options{Flushers: 1})
	defer b.Close()

	for i := 0; i < 3; i++ {
		_, err := b.Submit(context.Background(), i)
		require.NoError(t, err)
	}
	assert.Equal(t, []int{1, 1, 1}, sizes, "sequential callers are never delayed to wait for company")
}

func TestBatcher_ErrorReachesEveryCallerInTheBatch(t *testing.T) {
	boom := errors.New("boom")
	b := New(context.Background(), func(_ context.Context, subs []int) ([]int, error) {
		return nil, boom
	}, nil, Options{Flushers: 1})
	defer b.Close()
	_, err := b.Submit(context.Background(), 1)
	assert.ErrorIs(t, err, boom)
}

func TestBatcher_IsolateKeepsGoodCallersAlive(t *testing.T) {
	bad := errors.New("bad submission")
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	b := New(context.Background(), func(_ context.Context, subs []int) ([]int, error) {
		once.Do(func() { close(started); <-release })
		for _, s := range subs {
			if s == 13 {
				return nil, bad
			}
		}
		return subs, nil
	}, nil, Options{Flushers: 1, Isolate: true})
	defer b.Close()

	type res struct {
		v   int
		err error
	}
	inputs := []int{1, 13, 2, 3}
	out := make([]res, len(inputs))
	var wg sync.WaitGroup
	for i, in := range inputs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err := b.Submit(context.Background(), in)
			out[i] = res{v, err}
		}()
		if i == 0 {
			<-started
		}
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()

	for i, in := range inputs {
		if in == 13 {
			assert.ErrorIs(t, out[i].err, bad)
			continue
		}
		assert.NoError(t, out[i].err, "good submission %d must not fail because of the bad one", in)
		assert.Equal(t, in, out[i].v)
	}
}

func TestBatcher_CloseRejectsNewWork(t *testing.T) {
	b := New(context.Background(), func(_ context.Context, subs []int) ([]int, error) { return subs, nil }, nil, Options{})
	b.Close()
	_, err := b.Submit(context.Background(), 1)
	assert.ErrorIs(t, err, ErrClosed)
}

// Close must never leave a Submit waiting. Submit and Close race here on purpose:
// the buffered input channel is "ready" even after Close, which once let a
// submission slip in behind the stopped flushers and hang forever.
func TestBatcher_SubmitRacingCloseNeverHangs(t *testing.T) {
	for i := 0; i < 300; i++ {
		b := New(context.Background(), func(_ context.Context, subs []int) ([]int, error) { return subs, nil }, nil, Options{Flushers: 2})
		done := make(chan error, 1)
		go func() {
			_, err := b.Submit(context.Background(), 1)
			done <- err
		}()
		b.Close()
		select {
		case err := <-done:
			if err != nil {
				assert.ErrorIs(t, err, ErrClosed)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("iteration %d: Submit hung after Close", i)
		}
	}
}
