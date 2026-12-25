package events

import (
	"context"
	"hash/fnv"
	"sync"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/eventstore"
)

// logPublisher is the gateway side of the log pipeline.
type logPublisher interface {
	Publish(ctx context.Context, evts []domain.Event) error
}

// logSink is the tier M write strategy: events go to the raw-events log and
// the producer is answered once the broker has them on every in-sync replica.
// Whether an event is new, a duplicate or a conflict is decided a few
// milliseconds later by the dedup stage (docs/pipeline.md).
//
// The producer is still told early where that is cheap and certain: an
// identity this process has already published is answered "duplicate" (or
// "conflict" when the content differs) without a second write. That answer
// is a hint from memory, never the authority: the dedup stage decides, and a
// retry that reaches another gateway is simply decided there.
type logSink struct {
	pub  logPublisher
	hint *keyHint
}

func newLogSink(pub logPublisher) *logSink {
	return &logSink{pub: pub, hint: newKeyHint(hintGenerationSize)}
}

func (l *logSink) submit(ctx context.Context, evts []domain.Event) ([]sinkOutcome, error) {
	out := make([]sinkOutcome, len(evts))
	var (
		publish []domain.Event
		at      []int
	)
	batchSeen := make(map[string]string, len(evts))
	for i := range evts {
		e := &evts[i]
		k := hintKey(e)
		prior, known := batchSeen[k]
		if !known {
			prior, known = l.hint.get(k)
		}
		if known {
			if prior != "" && e.PayloadHash != "" && prior != e.PayloadHash {
				// Answered at once, but still written to the log: the dedup stage
				// is what records the anomaly, and a conflict is never dropped.
				out[i] = sinkOutcome{eventID: e.ID, status: StatusConflict}
				publish = append(publish, *e)
				continue
			}
			out[i] = sinkOutcome{eventID: e.ID, status: StatusIdempotent}
			continue
		}
		batchSeen[k] = e.PayloadHash
		out[i] = sinkOutcome{eventID: e.ID, status: StatusAccepted}
		publish = append(publish, *e)
		at = append(at, i)
	}
	if len(publish) == 0 {
		return out, nil
	}
	if err := l.pub.Publish(ctx, publish); err != nil {
		return nil, err
	}
	// Remember only what is durably in the log.
	for _, i := range at {
		l.hint.put(hintKey(&evts[i]), evts[i].PayloadHash)
	}
	return out, nil
}

// hintKey is project, a zero byte and the identity, built in a stack buffer so
// that the returned string is the only allocation.
func hintKey(e *domain.Event) string {
	var buf [96]byte
	k := append(append(buf[:0], e.ProjectID...), 0)
	return string(eventstore.AppendIdentityKey(k, e.Source, e.ID))
}

// ── recent-keys hint ─────────────────────────────────────────────────────────

const (
	hintShards = 32
	// hintGenerationSize is the entries a shard generation holds. Two
	// generations rotate, so the hint remembers between one and two
	// generations of the newest identities, in bounded memory.
	hintGenerationSize = 1 << 15
)

// keyHint is a bounded set of recently published identities. It is
// deliberately lossy: forgetting an identity only costs a second, harmless
// trip through the dedup stage.
type keyHint struct {
	shards [hintShards]hintShard
	size   int
}

type hintShard struct {
	mu        sync.Mutex
	cur, prev map[string]string
}

func newKeyHint(perShard int) *keyHint {
	h := &keyHint{size: perShard}
	for i := range h.shards {
		h.shards[i].cur = make(map[string]string)
	}
	return h
}

func (h *keyHint) shard(k string) *hintShard {
	f := fnv.New32a()
	_, _ = f.Write([]byte(k))
	return &h.shards[f.Sum32()%hintShards]
}

func (h *keyHint) get(k string) (string, bool) {
	s := h.shard(k)
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.cur[k]; ok {
		return v, true
	}
	v, ok := s.prev[k]
	return v, ok
}

func (h *keyHint) put(k, payloadHash string) {
	s := h.shard(k)
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.cur) >= h.size {
		s.prev, s.cur = s.cur, make(map[string]string, h.size)
	}
	s.cur[k] = payloadHash
}
