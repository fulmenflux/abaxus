package pipeline

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/rs/zerolog"
	"github.com/segmentio/kafka-go"
)

// Anomaly kinds written to the anomalies log.
const (
	KindPayloadConflict = "payload_conflict"
	KindUndecodable     = "undecodable_record"
)

// Anomaly is a record of the anomalies log. A conflict carries the event that
// was refused; the original stays accepted.
type Anomaly struct {
	Kind         string          `json:"kind"`
	ProjectID    string          `json:"project_id"`
	Source       string          `json:"source"`
	EventID      string          `json:"event_id"`
	ExistingHash string          `json:"existing_hash,omitempty"`
	IncomingHash string          `json:"incoming_hash,omitempty"`
	Payload      json.RawMessage `json:"payload"`
}

// maxDedupBatch bounds the records decided and committed together.
const maxDedupBatch = 2000

// Stats are the stage's counters since start.
type Stats struct {
	Read       int64
	Accepted   int64
	Duplicates int64
	Conflicts  int64
	Undecoded  int64
}

// Stage is the dedup stage: it owns the key shards of its raw partitions and
// decides new, duplicate or conflict for every record, exactly (ADR-021).
type Stage struct {
	cfg        config.PipelineConfig
	topics     Topics
	store      *KeyStore
	log        zerolog.Logger
	partitions []int
	now        func() time.Time

	accepted  *kafka.Writer
	anomalies *kafka.Writer

	read, newN, dups, confl, undec atomic.Int64
}

// NewStage opens the key store and prepares the producers. Call Run to start.
func NewStage(ctx context.Context, cfg config.PipelineConfig, t Topics, log zerolog.Logger) (*Stage, error) {
	total, err := PartitionCount(ctx, cfg.Brokers, t.Raw)
	if err != nil {
		return nil, fmt.Errorf("raw topic: %w", err)
	}
	parts, err := ParsePartitions(cfg.DedupPartitions, total)
	if err != nil {
		return nil, err
	}
	dir := cfg.DataDir
	if dir == "" {
		dir = "data/keystore"
	}
	store, err := OpenKeyStore(dir, cfg.CacheMB)
	if err != nil {
		return nil, err
	}
	return &Stage{
		cfg: cfg, topics: t, store: store, log: log, partitions: parts,
		now:       time.Now,
		accepted:  newWriter(cfg.Brokers, t.Accepted),
		anomalies: newWriter(cfg.Brokers, t.Anomalies),
	}, nil
}

// Stats returns the counters.
func (s *Stage) Stats() Stats {
	return Stats{Read: s.read.Load(), Accepted: s.newN.Load(), Duplicates: s.dups.Load(),
		Conflicts: s.confl.Load(), Undecoded: s.undec.Load()}
}

// Run decides records until ctx is cancelled, one goroutine per owned
// partition, then closes the key store.
func (s *Stage) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for _, p := range s.partitions {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.runPartition(ctx, p)
		}()
	}
	wg.Wait()
	_ = s.accepted.Close()
	_ = s.anomalies.Close()
	return s.store.Close()
}

func (s *Stage) runPartition(ctx context.Context, p int) {
	l := s.log.With().Str("stage", "dedup").Int("partition", p).Logger()
	for ctx.Err() == nil {
		if err := s.consume(ctx, p, l); err != nil && ctx.Err() == nil {
			l.Error().Err(err).Msg("dedup partition failed; restarting from the committed offset")
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}
}

// consume reads one partition from its committed offset until an error.
func (s *Stage) consume(ctx context.Context, p int, l zerolog.Logger) error {
	next, err := s.store.Offset(s.topics.Raw, p)
	if err != nil {
		return err
	}
	start := next
	if start == 0 {
		start = kafka.FirstOffset
	}
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: splitBrokers(s.cfg.Brokers), Topic: s.topics.Raw, Partition: p,
		MinBytes: 1, MaxBytes: 16 << 20, MaxWait: 10 * time.Millisecond, StartOffset: start,
	})
	defer func() { _ = r.Close() }()

	ch := make(chan kafka.Message, 4*maxDedupBatch)
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errc := make(chan error, 1)
	go func() {
		for {
			m, err := r.FetchMessage(rctx)
			if err != nil {
				errc <- err
				return
			}
			select {
			case ch <- m:
			case <-rctx.Done():
				errc <- rctx.Err()
				return
			}
		}
	}()

	batch := make([]kafka.Message, 0, maxDedupBatch)
	for {
		batch = batch[:0]
		select {
		case m := <-ch:
			batch = append(batch, m)
		case err := <-errc:
			return err
		case <-ctx.Done():
			return nil
		}
	drain:
		for len(batch) < maxDedupBatch {
			select {
			case m := <-ch:
				batch = append(batch, m)
			default:
				break drain
			}
		}
		if err := s.process(ctx, p, batch, l); err != nil {
			return err
		}
	}
}

// process decides one batch, publishes its outputs, then commits keys and
// offset together. The order is the point: a crash after the outputs and
// before the commit replays the batch and re-emits the same outputs, which
// the sink absorbs; a crash before the outputs loses nothing. The reverse
// order could lose an acknowledged event.
func (s *Stage) process(ctx context.Context, p int, batch []kafka.Message, l zerolog.Logger) error {
	d, err := s.decide(batch)
	if err != nil {
		return err
	}
	for attempt := 0; ; attempt++ {
		if err := s.publish(ctx, d); err == nil {
			break
		} else if ctx.Err() != nil {
			return nil
		} else {
			l.Error().Err(err).Int("attempt", attempt+1).Msg("publish failed; retrying the same batch")
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(backoff(attempt)):
			}
		}
	}
	err = s.store.Apply(Commit{
		Topic: s.topics.Raw, Partition: p, Next: batch[len(batch)-1].Offset + 1,
		Keys: d.keys, NoSync: s.cfg.KeyStoreNoSync,
	})
	if err != nil {
		return fmt.Errorf("commit key store: %w", err)
	}
	s.read.Add(int64(len(batch)))
	s.newN.Add(int64(len(d.accepted)))
	s.dups.Add(int64(d.dups))
	s.confl.Add(int64(d.conflicts))
	s.undec.Add(int64(d.undecoded))
	return nil
}

func (s *Stage) publish(ctx context.Context, d decisions) error {
	if len(d.accepted) > 0 {
		if err := s.accepted.WriteMessages(ctx, d.accepted...); err != nil {
			return err
		}
	}
	if len(d.anomalies) > 0 {
		if err := s.anomalies.WriteMessages(ctx, d.anomalies...); err != nil {
			return err
		}
	}
	return nil
}

func backoff(attempt int) time.Duration {
	d := 100 * time.Millisecond << min(attempt, 6)
	return min(d, 5*time.Second)
}

// decisions is the outcome of one batch.
type decisions struct {
	accepted  []kafka.Message
	anomalies []kafka.Message
	keys      []CommitKey
	dups      int
	conflicts int
	undecoded int
}

// decide classifies every record of a batch against the key store and against
// the records before it in the same batch. It writes nothing.
func (s *Stage) decide(batch []kafka.Message) (decisions, error) {
	var d decisions
	seen := make(map[string]string, len(batch)) // identity -> payload hash decided in this batch
	nowSec := s.now().Unix()
	for i := range batch {
		m := &batch[i]
		project, ident, ok := splitRawKey(m.Key)
		if !ok {
			d.undecoded++
			d.anomalies = append(d.anomalies, anomalyMsg(Anomaly{Kind: KindUndecodable, Payload: rawJSON(m.Value)}, m.Key))
			continue
		}
		hash := header(m, headerPayloadHash)
		mapKey := string(m.Key)

		existing, found := seen[mapKey]
		if !found {
			e, ok, err := s.store.Get(project, ident)
			if err != nil {
				// A read error must never turn into "new": abandon the batch and
				// restart from the committed offset.
				return decisions{}, fmt.Errorf("key store read: %w", err)
			}
			found, existing = ok, e.PayloadHash
		}
		if found {
			if existing != "" && hash != "" && existing != hash {
				d.conflicts++
				a := Anomaly{Kind: KindPayloadConflict, ProjectID: project,
					ExistingHash: existing, IncomingHash: hash, Payload: rawJSON(m.Value)}
				// Conflicts are rare: decode the event only to name it.
				var ev domain.Event
				if DecodeRecord(m.Value, &ev) == nil {
					a.EventID, a.Source = ev.ID, ev.Source
				}
				d.anomalies = append(d.anomalies, anomalyMsg(a, m.Key))
			} else {
				d.dups++
			}
			continue
		}
		seen[mapKey] = hash
		d.keys = append(d.keys, CommitKey{Project: project, Key: ident,
			Entry: Entry{PayloadHash: hash, FirstSeen: nowSec}})
		d.accepted = append(d.accepted, kafka.Message{
			Key:   append(append([]byte(project), 0), header(m, headerSubject)...),
			Value: m.Value,
			Headers: []kafka.Header{
				{Key: "rp", Value: binary.BigEndian.AppendUint32(nil, uint32(m.Partition))},
				{Key: "ro", Value: binary.BigEndian.AppendUint64(nil, uint64(m.Offset))},
			},
		})
	}
	return d, nil
}

func anomalyMsg(a Anomaly, key []byte) kafka.Message {
	v, _ := json.Marshal(a)
	return kafka.Message{Key: key, Value: v}
}

// rawJSON returns the record as JSON (a binary record is re-encoded) when it
// is valid JSON, otherwise a JSON string holding it, so the anomaly record
// stays valid JSON whatever the producer sent.
func rawJSON(b []byte) json.RawMessage {
	b, _ = RecordJSON(b)
	if json.Valid(b) {
		return b
	}
	q, _ := json.Marshal(string(b))
	return q
}
