package bench

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Config is shared by every scenario.
type Config struct {
	RunID       string
	Events      int           // total distinct events for throughput scenarios
	Concurrency int           // parallel client workers
	BatchSize   int           // events per request for batch scenarios
	Customers   int           // distinct customers to spread usage over
	Copies      int           // duplicate scenarios: how many times each event is sent
	DrainWait   time.Duration // how long to wait for aggregates to catch up
}

// Report is one scenario's result, serialised as JSON.
type Report struct {
	Scenario        string  `json:"scenario"`
	Config          Config  `json:"config"`
	Sent            int64   `json:"sent_events"`
	Requests        int64   `json:"requests"`
	Errors          int64   `json:"request_errors"`
	NonAccepted     int64   `json:"non_2xx"`
	AckSeconds      float64 `json:"ack_seconds"`
	AckEventsPerSec float64 `json:"ack_events_per_sec"`
	Latency         Latency `json:"latency"`

	// Freshness: time from the last ack until aggregates account for every
	// distinct event, and the resulting end-to-end rate.
	DrainSeconds    float64 `json:"drain_seconds"`
	E2EEventsPerSec float64 `json:"e2e_events_per_sec"`

	Expected   Expected `json:"expected"`
	Stored     Totals   `json:"stored"`
	Violations []string `json:"violations"`
}

// Expected is what a correct system must hold after the run.
type Expected struct {
	Events int64 `json:"events"`
	Value  int64 `json:"value"`
	// SkipAggregates is set when the scenario uses a path that invalidates
	// materialised aggregates by design (backfill), so only the event table
	// is checked.
	SkipAggregates bool `json:"skip_aggregates,omitempty"`
}

// Scenario sends a workload and states what the database must hold.
type Scenario interface {
	Name() string
	// Run sends the workload and returns the request latencies, the number of
	// requests and errors, and the expected stored totals.
	Run(ctx context.Context, c *Client, cfg Config) (lat []time.Duration, requests, errs, nonOK int64, exp Expected, err error)
}

type eventJSON struct {
	ID      string         `json:"id"`
	Type    string         `json:"type"`
	Subject string         `json:"subject"`
	Time    string         `json:"time,omitempty"`
	Data    map[string]any `json:"data"`
}

// Real usage events carry dimensions (model, region, ...). Without them the
// payload is unrealistically cheap to store and to index.
var benchProps = map[string]any{"model": "large", "region": "eu-west", "direction": "output"}

func mkEvent(cfg Config, i int) eventJSON {
	return eventJSON{
		ID:      fmt.Sprintf("%s-e%d", cfg.RunID, i),
		Type:    "bench.requests",
		Subject: fmt.Sprintf("%s-c%d", cfg.RunID, i%max(cfg.Customers, 1)),
		Data:    map[string]any{"value": 1, "properties": benchProps},
	}
}

// pool runs jobs across cfg.Concurrency workers and collects latencies.
type pool struct {
	mu       sync.Mutex
	lat      []time.Duration
	requests atomic.Int64
	errs     atomic.Int64
	nonOK    atomic.Int64
}

func (p *pool) record(code int, d time.Duration, err error) {
	p.requests.Add(1)
	switch {
	case err != nil:
		p.errs.Add(1)
	case code < 200 || code >= 300:
		p.nonOK.Add(1)
	}
	p.mu.Lock()
	p.lat = append(p.lat, d)
	p.mu.Unlock()
}

func (p *pool) run(ctx context.Context, workers int, jobs <-chan func()) {
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				if ctx.Err() != nil {
					return
				}
				j()
			}
		}()
	}
	wg.Wait()
}

// ── rest-single: one event per request ───────────────────────────────────────

type restSingle struct{}

func (restSingle) Name() string { return "rest-single" }

func (restSingle) Run(ctx context.Context, c *Client, cfg Config) ([]time.Duration, int64, int64, int64, Expected, error) {
	bodies := make([][]byte, cfg.Events)
	for i := range bodies {
		b, _ := json.Marshal(mkEvent(cfg, i))
		bodies[i] = b
	}
	p := &pool{lat: make([]time.Duration, 0, cfg.Events)}
	jobs := make(chan func(), cfg.Concurrency*2)
	go func() {
		defer close(jobs)
		for i := range bodies {
			b := bodies[i]
			jobs <- func() { code, d, err := c.Post(ctx, "/v1/events", b); p.record(code, d, err) }
		}
	}()
	p.run(ctx, cfg.Concurrency, jobs)
	return p.lat, p.requests.Load(), p.errs.Load(), p.nonOK.Load(), Expected{Events: int64(cfg.Events), Value: int64(cfg.Events)}, nil
}

// ── rest-batch: BatchSize events per request ────────────────────────────────

type restBatch struct{}

func (restBatch) Name() string { return "rest-batch" }

func (restBatch) Run(ctx context.Context, c *Client, cfg Config) ([]time.Duration, int64, int64, int64, Expected, error) {
	bs := max(cfg.BatchSize, 1)
	var bodies [][]byte
	for i := 0; i < cfg.Events; i += bs {
		end := min(i+bs, cfg.Events)
		evs := make([]eventJSON, 0, end-i)
		for k := i; k < end; k++ {
			evs = append(evs, mkEvent(cfg, k))
		}
		b, _ := json.Marshal(map[string]any{"events": evs})
		bodies = append(bodies, b)
	}
	p := &pool{lat: make([]time.Duration, 0, len(bodies))}
	jobs := make(chan func(), cfg.Concurrency*2)
	go func() {
		defer close(jobs)
		for i := range bodies {
			b := bodies[i]
			jobs <- func() { code, d, err := c.Post(ctx, "/v1/events/batch", b); p.record(code, d, err) }
		}
	}()
	p.run(ctx, cfg.Concurrency, jobs)
	return p.lat, p.requests.Load(), p.errs.Load(), p.nonOK.Load(), Expected{Events: int64(cfg.Events), Value: int64(cfg.Events)}, nil
}

// ── duplicates: every distinct event is sent Copies times, concurrently ─────

type duplicates struct{}

func (duplicates) Name() string { return "duplicates" }

// Run fires all copies of each event at the same moment and omits `time`, so a
// retry cannot be told apart from the original by timestamp. A correct system
// stores each event once however many copies race.
func (duplicates) Run(ctx context.Context, c *Client, cfg Config) ([]time.Duration, int64, int64, int64, Expected, error) {
	copies := max(cfg.Copies, 2)
	n := correctnessEvents(cfg)
	p := &pool{}
	// Every copy of an event is its own goroutine released together, so they
	// genuinely race. Several events are in flight at once.
	groups := max(cfg.Concurrency/copies, 1)
	next := make(chan int)
	go func() {
		defer close(next)
		for i := 0; i < n; i++ {
			next <- i
		}
	}()
	var gwg sync.WaitGroup
	for g := 0; g < groups; g++ {
		gwg.Add(1)
		go func() {
			defer gwg.Done()
			for i := range next {
				if ctx.Err() != nil {
					return
				}
				b, _ := json.Marshal(mkEvent(cfg, i))
				var wg sync.WaitGroup
				start := make(chan struct{})
				for k := 0; k < copies; k++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-start
						code, d, err := c.Post(ctx, "/v1/events", b)
						p.record(code, d, err)
					}()
				}
				close(start)
				wg.Wait()
			}
		}()
	}
	gwg.Wait()
	return p.lat, p.requests.Load(), p.errs.Load(), p.nonOK.Load(), Expected{Events: int64(n), Value: int64(n)}, nil
}

// correctnessEvents caps scenarios that exist to prove correctness, not speed:
// they send each event several times, so a large count only slows the run.
func correctnessEvents(cfg Config) int { return min(cfg.Events, 5000) }

// ── cross-channel: the same event through single, batch and backfill ───────

type crossChannel struct{}

func (crossChannel) Name() string { return "cross-channel" }

func (crossChannel) Run(ctx context.Context, c *Client, cfg Config) ([]time.Duration, int64, int64, int64, Expected, error) {
	p := &pool{}
	n := correctnessEvents(cfg)
	for i := 0; i < n; i++ {
		ev := mkEvent(cfg, i)
		single, _ := json.Marshal(ev)
		batch, _ := json.Marshal(map[string]any{"events": []eventJSON{ev}})
		code, d, err := c.Post(ctx, "/v1/events", single)
		p.record(code, d, err)
		code, d, err = c.Post(ctx, "/v1/events/batch", batch)
		p.record(code, d, err)
		code, d, err = c.Post(ctx, "/v1/events/backfill", batch)
		p.record(code, d, err)
	}
	return p.lat, p.requests.Load(), p.errs.Load(), p.nonOK.Load(), Expected{Events: int64(n), Value: int64(n), SkipAggregates: true}, nil
}

// Scenarios is the registry used by the command.
var Scenarios = map[string]Scenario{
	"rest-single":   restSingle{},
	"rest-batch":    restBatch{},
	"duplicates":    duplicates{},
	"cross-channel": crossChannel{},
}

// Execute runs one scenario end to end: send, wait for drain, verify.
func Execute(ctx context.Context, s Scenario, c *Client, v *Verifier, cfg Config) (Report, error) {
	r := Report{Scenario: s.Name(), Config: cfg}
	before, err := v.Read(ctx, cfg.RunID)
	if err != nil {
		return r, err
	}
	start := time.Now()
	lat, reqs, errs, nonOK, exp, err := s.Run(ctx, c, cfg)
	if err != nil {
		return r, err
	}
	ack := time.Since(start)
	r.Requests, r.Errors, r.NonAccepted, r.Expected = reqs, errs, nonOK, exp
	r.Latency = Summarise(lat)
	r.AckSeconds = ack.Seconds()
	r.Sent = exp.Events
	if r.AckSeconds > 0 {
		r.AckEventsPerSec = float64(exp.Events) / r.AckSeconds
	}

	drain, totals, err := v.WaitDrained(ctx, cfg.RunID, exp.Events, exp.SkipAggregates, cfg.DrainWait)
	if err != nil {
		return r, err
	}
	r.DrainSeconds = drain.Seconds()
	if total := ack + drain; total > 0 {
		r.E2EEventsPerSec = float64(exp.Events) / total.Seconds()
	}
	// Give any straggling duplicate a moment to land before judging.
	time.Sleep(500 * time.Millisecond)
	if totals, err = v.Read(ctx, cfg.RunID); err != nil {
		return r, err
	}
	r.Stored = totals

	if totals.Events != exp.Events {
		r.Violations = append(r.Violations, fmt.Sprintf("events stored = %d, expected %d", totals.Events, exp.Events))
	}
	if !exp.SkipAggregates {
		if totals.AggregateCount != exp.Events {
			r.Violations = append(r.Violations, fmt.Sprintf("aggregate event_count = %d, expected %d (diff %d)",
				totals.AggregateCount, exp.Events, totals.AggregateCount-exp.Events))
		}
		if !totals.AggregateValue.Equal(decimalFromInt(exp.Value)) {
			r.Violations = append(r.Violations, fmt.Sprintf("aggregate value = %s, expected %d", totals.AggregateValue, exp.Value))
		}
	}
	if d := totals.QueueFailed - before.QueueFailed; d > 0 {
		r.Violations = append(r.Violations, fmt.Sprintf("%d queue messages moved to failed state (usage silently dropped)", d))
	}
	if errs > 0 {
		r.Violations = append(r.Violations, fmt.Sprintf("%d transport errors", errs))
	}
	return r, nil
}
