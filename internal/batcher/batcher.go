// Package batcher coalesces concurrent calls into one downstream call (group
// commit). While a flush is in progress, new submissions queue up and go out
// together in the next one, so an idle system adds no latency and a busy one
// amortises the cost of a database round trip over every waiting caller.
package batcher

import (
	"context"
	"errors"
	"sync"
)

// ErrClosed is returned by Submit after Close.
var ErrClosed = errors.New("batcher: closed")

// FlushFunc processes the submissions of one batch. It must return exactly one
// result per submission, in order. A returned error is given to every
// submission in the batch unless Isolate is set (see Options).
type FlushFunc[In, Out any] func(ctx context.Context, subs []In) ([]Out, error)

// Options tunes a Batcher.
type Options struct {
	// Flushers is the number of concurrent flush loops (parallel commits).
	// Default 4.
	Flushers int
	// MaxSubmissions caps how many submissions go into one flush. Default 256.
	MaxSubmissions int
	// MaxWeight stops a flush from growing once the summed weight of its
	// submissions reaches it. The weight of a submission is given to New
	// (for example its event count). 0 means unlimited.
	MaxWeight int
	// Isolate makes a failed multi-submission flush retry each submission on
	// its own, so one bad submission cannot fail the callers batched with it.
	Isolate bool
}

type request[In, Out any] struct {
	in   In
	resp chan response[Out]
}

type response[Out any] struct {
	out Out
	err error
}

// Batcher groups submissions. Create with New and stop with Close.
type Batcher[In, Out any] struct {
	flush  FlushFunc[In, Out]
	weight func(In) int
	opts   Options

	in   chan request[In, Out]
	done chan struct{}
	wg   sync.WaitGroup

	// mu guards closed. Submit enqueues under the read lock and Close flips
	// closed under the write lock, so once Close has returned no submission
	// can be enqueued behind the flushers' backs and wait forever.
	mu     sync.RWMutex
	closed bool
}

// New starts the flush loops. The context given to flush is derived from ctx,
// which should live as long as the batcher.
func New[In, Out any](ctx context.Context, flush FlushFunc[In, Out], weight func(In) int, opts Options) *Batcher[In, Out] {
	if opts.Flushers < 1 {
		opts.Flushers = 4
	}
	if opts.MaxSubmissions < 1 {
		opts.MaxSubmissions = 256
	}
	b := &Batcher[In, Out]{
		flush:  flush,
		weight: weight,
		opts:   opts,
		in:     make(chan request[In, Out], opts.MaxSubmissions*opts.Flushers),
		done:   make(chan struct{}),
	}
	for i := 0; i < opts.Flushers; i++ {
		b.wg.Add(1)
		go b.loop(ctx)
	}
	return b
}

// Submit adds in to the next batch and waits for its result.
func (b *Batcher[In, Out]) Submit(ctx context.Context, in In) (Out, error) {
	var zero Out
	req := request[In, Out]{in: in, resp: make(chan response[Out], 1)}

	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return zero, ErrClosed
	}
	select {
	case b.in <- req:
		b.mu.RUnlock()
	case <-ctx.Done():
		b.mu.RUnlock()
		return zero, ctx.Err()
	}
	select {
	case r := <-req.resp:
		return r.out, r.err
	case <-ctx.Done():
		// The submission may still be flushed; callers rely on idempotency.
		return zero, ctx.Err()
	}
}

// Close stops accepting submissions, waits for in-flight flushes, and fails
// anything still queued with ErrClosed. It is safe to call more than once.
func (b *Batcher[In, Out]) Close() {
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		close(b.done)
	}
	b.mu.Unlock()
	b.wg.Wait()
	b.drainWithError()
}

func (b *Batcher[In, Out]) loop(ctx context.Context) {
	defer b.wg.Done()
	for {
		var first request[In, Out]
		select {
		case first = <-b.in:
		case <-b.done:
			b.drainWithError()
			return
		case <-ctx.Done():
			b.drainWithError()
			return
		}
		batch := []request[In, Out]{first}
		weight := b.cost(first.in)
	fill:
		for len(batch) < b.opts.MaxSubmissions && (b.opts.MaxWeight == 0 || weight < b.opts.MaxWeight) {
			select {
			case r := <-b.in:
				batch = append(batch, r)
				weight += b.cost(r.in)
			default:
				break fill
			}
		}
		b.run(ctx, batch)
	}
}

func (b *Batcher[In, Out]) cost(in In) int {
	if b.weight == nil {
		return 1
	}
	return b.weight(in)
}

func (b *Batcher[In, Out]) run(ctx context.Context, batch []request[In, Out]) {
	ins := make([]In, len(batch))
	for i, r := range batch {
		ins[i] = r.in
	}
	outs, err := b.flush(ctx, ins)
	if err == nil && len(outs) != len(batch) {
		err = errors.New("batcher: flush returned the wrong number of results")
	}
	if err != nil && b.opts.Isolate && len(batch) > 1 {
		for _, r := range batch {
			o, e := b.flush(ctx, []In{r.in})
			if e == nil && len(o) != 1 {
				e = errors.New("batcher: flush returned the wrong number of results")
			}
			var out Out
			if e == nil {
				out = o[0]
			}
			r.resp <- response[Out]{out: out, err: e}
		}
		return
	}
	for i, r := range batch {
		var out Out
		if err == nil {
			out = outs[i]
		}
		r.resp <- response[Out]{out: out, err: err}
	}
}

func (b *Batcher[In, Out]) drainWithError() {
	for {
		select {
		case r := <-b.in:
			r.resp <- response[Out]{err: ErrClosed}
		default:
			return
		}
	}
}
