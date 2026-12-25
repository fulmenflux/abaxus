package events

import (
	"context"
	"sync"

	"github.com/abaxus/abaxus-api/internal/batcher"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/abaxus/abaxus-api/internal/queue"
)

// sink is where validated, policy-checked events go. Two strategies exist:
//
//   - directSink writes them synchronously with exactly-once semantics
//     (default when the queue and the store share a Postgres database): the
//     producer is acknowledged after the events are stored AND counted, and is
//     told definitively whether each one was new, a duplicate or a conflict.
//   - queueSink publishes them to the queue for the worker (Kafka transport,
//     ClickHouse store): the producer is acknowledged once they are durably
//     queued, and duplicates are decided later by the worker.
type sink interface {
	submit(ctx context.Context, evts []domain.Event) ([]sinkOutcome, error)
}

// sinkOutcome is what the sink reports per event.
type sinkOutcome struct {
	eventID string
	status  string // StatusAccepted | StatusIdempotent | StatusConflict
}

// ── queueSink ────────────────────────────────────────────────────────────────

type queueSink struct{ repo EventRepository }

func (q queueSink) submit(ctx context.Context, evts []domain.Event) ([]sinkOutcome, error) {
	refs := make([]eventstore.KeyRef, len(evts))
	for i, e := range evts {
		refs[i] = eventstore.KeyRef{ProjectID: e.ProjectID, Source: e.Source, ID: e.ID}
	}
	// Advisory: a failed lookup must not fail the ingest; the worker decides.
	known, _ := q.repo.LookupKeys(ctx, refs)

	out := make([]sinkOutcome, len(evts))
	items := make([]queue.Item, 0, len(evts))
	for i, e := range evts {
		info, exists := known[refs[i]]
		switch {
		case exists && info.PayloadHash != "" && e.PayloadHash != "" && info.PayloadHash != e.PayloadHash:
			// Reused id with different content. Still enqueued so the worker
			// records the anomaly; the producer is told straight away.
			out[i] = sinkOutcome{eventID: e.ID, status: StatusConflict}
		case exists:
			out[i] = sinkOutcome{eventID: info.EventID, status: StatusIdempotent}
			continue
		default:
			out[i] = sinkOutcome{eventID: e.ID, status: StatusAccepted}
		}
		payload, err := jsonMarshal(e)
		if err != nil {
			return nil, err
		}
		items = append(items, queue.Item{EventID: e.ID, Payload: payload})
	}
	if len(items) == 0 {
		return out, nil
	}
	if err := q.repo.Enqueue(ctx, items); err != nil {
		return nil, err
	}
	return out, nil
}

// ── directSink ───────────────────────────────────────────────────────────────

// directSink coalesces concurrent submissions into one transaction (group
// commit). A single-event request therefore costs a fraction of a statement,
// and an idle system pays no extra latency.
type directSink struct {
	repo     EventRepository
	flushers int

	once sync.Once
	b    *batcher.Batcher[[]domain.Event, []eventstore.Outcome]
}

// maxEventsPerCommit bounds one group-commit transaction.
const maxEventsPerCommit = 2000

func (d *directSink) start() {
	d.b = batcher.New(context.Background(), d.flush,
		func(evts []domain.Event) int { return len(evts) },
		batcher.Options{Flushers: d.flushers, MaxSubmissions: 512, MaxWeight: maxEventsPerCommit, Isolate: true})
}

func (d *directSink) flush(ctx context.Context, subs [][]domain.Event) ([][]eventstore.Outcome, error) {
	n := 0
	for _, s := range subs {
		n += len(s)
	}
	all := make([]domain.Event, 0, n)
	for _, s := range subs {
		all = append(all, s...)
	}
	res, err := d.repo.WriteDirect(ctx, all, eventstore.WriteLive)
	if err != nil {
		return nil, err
	}
	out := make([][]eventstore.Outcome, len(subs))
	pos := 0
	for i, s := range subs {
		out[i] = res.Outcomes[pos : pos+len(s)]
		pos += len(s)
	}
	return out, nil
}

func (d *directSink) submit(ctx context.Context, evts []domain.Event) ([]sinkOutcome, error) {
	d.once.Do(d.start)
	outcomes, err := d.b.Submit(ctx, evts)
	if err != nil {
		return nil, err
	}
	out := make([]sinkOutcome, len(evts))
	for i, o := range outcomes {
		switch o {
		case eventstore.OutcomeNew:
			out[i] = sinkOutcome{eventID: evts[i].ID, status: StatusAccepted}
		case eventstore.OutcomeDuplicate:
			out[i] = sinkOutcome{eventID: evts[i].ID, status: StatusIdempotent}
		case eventstore.OutcomeConflict:
			out[i] = sinkOutcome{eventID: evts[i].ID, status: StatusConflict}
		}
	}
	return out, nil
}
