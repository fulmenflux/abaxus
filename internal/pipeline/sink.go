package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
	"github.com/segmentio/kafka-go"
)

const (
	// SinkGroup is the consumer group of the accepted-events sink.
	SinkGroup = "abaxus-sink"
	// AnomalyGroup is the consumer group of the anomalies writer.
	AnomalyGroup = "abaxus-sink-anomalies"

	maxSinkBatch = 1000
	// maxPoisonAttempts is how often a single event that PostgreSQL refuses is
	// retried before it is parked on the dead topic.
	maxPoisonAttempts = 3
)

// SinkStats are the sink's counters since start.
type SinkStats struct {
	Events     int64 // events handed to PostgreSQL
	Duplicates int64 // already counted: a replay absorbed by the key claim
	Anomalies  int64
	Dead       int64
}

// Sink writes accepted events and their aggregates to PostgreSQL, and
// anomalies to ingest_anomalies. It is the only place usage is counted.
//
// Delivery from the accepted log is at-least-once: a crash between the commit
// to PostgreSQL and the commit of the log offset delivers a batch again. The
// write goes through the same key claim as direct mode, so the second
// delivery is a counted duplicate, never a second count.
type Sink struct {
	db      *pgxpool.Pool
	bw      eventstore.BatchWriter
	cfg     config.PipelineConfig
	topics  Topics
	log     zerolog.Logger
	dead    *kafka.Writer
	workers int

	events, dups, anoms, deadN atomic.Int64
}

// NewSink returns a sink writing through bw, which must join a PostgreSQL
// transaction (the PostgreSQL and TimescaleDB stores do).
func NewSink(db *pgxpool.Pool, bw eventstore.BatchWriter, cfg config.PipelineConfig, t Topics, log zerolog.Logger) *Sink {
	w := cfg.SinkWorkers
	if w <= 0 {
		w = 4
	}
	return &Sink{db: db, bw: bw, cfg: cfg, topics: t, log: log, workers: w, dead: newWriter(cfg.Brokers, t.Dead)}
}

// Stats returns the counters.
func (s *Sink) Stats() SinkStats {
	return SinkStats{Events: s.events.Load(), Duplicates: s.dups.Load(), Anomalies: s.anoms.Load(), Dead: s.deadN.Load()}
}

// Run starts the workers and returns when ctx is cancelled and they stopped.
func (s *Sink) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for i := 0; i < s.workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.loop(ctx, s.topics.Accepted, SinkGroup, maxSinkBatch, s.writeEvents)
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		s.loop(ctx, s.topics.Anomalies, AnomalyGroup, 200, s.writeAnomalies)
	}()
	wg.Wait()
	_ = s.dead.Close()
}

// loop reads a topic through a consumer group, hands batches to write, and
// commits the offsets only after write succeeded.
func (s *Sink) loop(ctx context.Context, topic, group string, max int, write func(context.Context, []kafka.Message) error) {
	l := s.log.With().Str("stage", "sink").Str("topic", topic).Logger()
	for ctx.Err() == nil {
		r := kafka.NewReader(kafka.ReaderConfig{
			Brokers: splitBrokers(s.cfg.Brokers), Topic: topic, GroupID: group,
			MinBytes: 1, MaxBytes: 16 << 20, MaxWait: 10 * time.Millisecond,
			StartOffset: kafka.FirstOffset,
		})
		err := s.consume(ctx, r, max, write, l)
		_ = r.Close()
		if err != nil && ctx.Err() == nil {
			l.Error().Err(err).Msg("sink reader failed; restarting")
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}
}

func (s *Sink) consume(ctx context.Context, r *kafka.Reader, max int, write func(context.Context, []kafka.Message) error, l zerolog.Logger) error {
	ch := make(chan kafka.Message, 2*max)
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
	batch := make([]kafka.Message, 0, max)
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
		for len(batch) < max {
			select {
			case m := <-ch:
				batch = append(batch, m)
			default:
				break drain
			}
		}
		// Retry until written: giving up would skip the events. A database
		// outage therefore stalls the sink and the log absorbs the backlog.
		for attempt := 0; ; attempt++ {
			err := write(ctx, batch)
			if err == nil {
				break
			}
			if ctx.Err() != nil {
				return nil
			}
			l.Error().Err(err).Int("attempt", attempt+1).Msg("write failed; retrying the same batch")
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(backoff(attempt)):
			}
		}
		if err := r.CommitMessages(ctx, batch...); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("commit offsets: %w", err)
		}
	}
}

// writeEvents decodes a batch and stores it. An event PostgreSQL refuses for
// a reason that belongs to the event (data or constraint error) is isolated by
// bisection and parked on the dead topic after a few attempts; any other error
// is an outage and is returned so the whole batch is retried.
func (s *Sink) writeEvents(ctx context.Context, msgs []kafka.Message) error {
	evts := make([]domain.Event, 0, len(msgs))
	src := make([]kafka.Message, 0, len(msgs))
	for _, m := range msgs {
		var e domain.Event
		if err := DecodeRecord(m.Value, &e); err != nil {
			if err := s.park(ctx, m, "undecodable: "+err.Error()); err != nil {
				return err
			}
			continue
		}
		evts = append(evts, e)
		src = append(src, m)
	}
	return s.store(ctx, evts, src)
}

func (s *Sink) store(ctx context.Context, evts []domain.Event, src []kafka.Message) error {
	if len(evts) == 0 {
		return nil
	}
	res, err := s.writeTx(ctx, evts)
	if err == nil {
		s.events.Add(int64(len(evts)))
		s.dups.Add(int64(res.Duplicates))
		return nil
	}
	if !isPoison(err) {
		return err
	}
	if len(evts) > 1 {
		mid := len(evts) / 2
		if err := s.store(ctx, evts[:mid], src[:mid]); err != nil {
			return err
		}
		return s.store(ctx, evts[mid:], src[mid:])
	}
	for attempt := 1; attempt < maxPoisonAttempts; attempt++ {
		if res, err = s.writeTx(ctx, evts); err == nil {
			s.events.Add(1)
			s.dups.Add(int64(res.Duplicates))
			return nil
		}
		if !isPoison(err) {
			return err
		}
	}
	s.log.Error().Err(err).Str("event_id", evts[0].ID).Msg("event refused by PostgreSQL; parked on the dead topic, usage NOT counted until it is fixed and replayed")
	return s.park(ctx, src[0], err.Error())
}

func (s *Sink) writeTx(ctx context.Context, evts []domain.Event) (eventstore.WriteResult, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return eventstore.WriteResult{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	res, err := s.bw.WriteBatch(ctx, tx, evts, eventstore.WriteLive)
	if err != nil {
		return res, err
	}
	return res, tx.Commit(ctx)
}

// park writes a record to the dead topic. It returns an error when that fails,
// so the record is never dropped. A binary record is parked as JSON, so the
// dead topic is always readable and can be fixed and republished by hand; one
// that cannot be decoded is parked as it came.
func (s *Sink) park(ctx context.Context, m kafka.Message, reason string) error {
	s.deadN.Add(1)
	v, _ := RecordJSON(m.Value)
	return s.dead.WriteMessages(ctx, kafka.Message{
		Key: m.Key, Value: v,
		Headers: []kafka.Header{{Key: "reason", Value: []byte(reason)}},
	})
}

// isPoison reports whether the error belongs to the data (SQLSTATE class 22
// data exception, 23 integrity constraint) rather than to the database being
// unavailable, deadlocked or shutting down.
func isPoison(err error) bool {
	var pg *pgconn.PgError
	if !errors.As(err, &pg) {
		return false
	}
	return strings.HasPrefix(pg.Code, "22") || strings.HasPrefix(pg.Code, "23")
}

// writeAnomalies records conflicts in ingest_anomalies, once per
// (project, source, event, kind, content), so a replayed record adds nothing.
func (s *Sink) writeAnomalies(ctx context.Context, msgs []kafka.Message) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, m := range msgs {
		var a Anomaly
		if err := json.Unmarshal(m.Value, &a); err != nil {
			s.log.Error().Err(err).Msg("undecodable anomaly record skipped")
			continue
		}
		payload := []byte(a.Payload)
		if len(payload) == 0 {
			payload = []byte("null")
		}
		tag, err := tx.Exec(ctx, `
			INSERT INTO ingest_anomalies (project_id, source, event_id, kind, existing_hash, incoming_hash, payload)
			SELECT $1, $2, $3, $4, $5, $6, $7::jsonb
			WHERE NOT EXISTS (
			  SELECT 1 FROM ingest_anomalies
			   WHERE project_id = $1 AND source = $2 AND event_id = $3 AND kind = $4
			     AND incoming_hash IS NOT DISTINCT FROM $6)`,
			a.ProjectID, a.Source, a.EventID, a.Kind, nullIfEmpty(a.ExistingHash), nullIfEmpty(a.IncomingHash), payload)
		if err != nil {
			return err
		}
		s.anoms.Add(tag.RowsAffected())
	}
	return tx.Commit(ctx)
}

func nullIfEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
