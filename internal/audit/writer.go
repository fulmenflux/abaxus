// Package audit provides an async, batched audit log writer backed by PostgreSQL.
//
// Usage:
//
//	w := audit.New(pool, logger)
//	go w.Run(ctx)            // start background flusher
//	w.Log("customer.created", "customer", customerID, map[string]any{"name": name})
//	w.Stop()                 // call on shutdown to flush remaining entries
package audit

import (
	"context"
	"encoding/json"
	"time"

	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

const (
	bufferSize    = 4096
	maxBatchSize  = 100
	flushInterval = 500 * time.Millisecond
)

// Entry is a single audit event queued for writing.
type Entry struct {
	ID         string
	EventType  string
	EntityType string
	EntityID   string
	Actor      string
	Metadata   map[string]any
	CreatedAt  time.Time
}

// Writer batches audit entries and flushes them to the audit_logs table,
// hash-chaining each entry to the previous one (ADR-004). lastHash is only
// ever touched by the Run goroutine — Writer has exactly one writer, so no
// lock is needed to keep the chain ordered.
type Writer struct {
	pool     *pgxpool.Pool
	log      zerolog.Logger
	ch       chan Entry
	doneCh   chan struct{}
	lastHash string
}

// New creates a Writer. Call Run in a goroutine and Stop on shutdown.
func New(pool *pgxpool.Pool, log zerolog.Logger) *Writer {
	return &Writer{
		pool:   pool,
		log:    log,
		ch:     make(chan Entry, bufferSize),
		doneCh: make(chan struct{}),
	}
}

// Log enqueues an audit entry. It never blocks: if the buffer is full the entry
// is dropped and a warning is logged.
func (w *Writer) Log(eventType, entityType, entityID string, metadata map[string]any) {
	w.LogAs("system", eventType, entityType, entityID, metadata)
}

// LogAs is like Log but lets callers specify the actor (e.g. an API key ID).
func (w *Writer) LogAs(actor, eventType, entityType, entityID string, metadata map[string]any) {
	if w == nil {
		return
	}
	if actor == "" {
		actor = "system"
	}
	e := Entry{
		ID:         idgen.NewULID(),
		EventType:  eventType,
		EntityType: entityType,
		EntityID:   entityID,
		Actor:      actor,
		Metadata:   metadata,
		CreatedAt:  time.Now().UTC(),
	}
	select {
	case w.ch <- e:
	default:
		w.log.Warn().
			Str("event_type", eventType).
			Str("entity_id", entityID).
			Msg("audit buffer full; entry dropped")
	}
}

// Run starts the background flush loop. It returns when ctx is cancelled.
// After ctx is done it performs one final flush of any remaining entries.
func (w *Writer) Run(ctx context.Context) {
	defer close(w.doneCh)
	w.bootstrapChain(ctx)
	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()

	batch := make([]Entry, 0, maxBatchSize)

	flush := func() {
		if len(batch) == 0 {
			return
		}
		if err := w.writeBatch(context.Background(), batch); err != nil {
			w.log.Error().Err(err).Int("count", len(batch)).Msg("audit batch write failed")
		}
		batch = batch[:0]
	}

	for {
		select {
		case e := <-w.ch:
			batch = append(batch, e)
			if len(batch) >= maxBatchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		case <-ctx.Done():
			// Drain remaining entries.
			for {
				select {
				case e := <-w.ch:
					batch = append(batch, e)
				default:
					flush()
					return
				}
			}
		}
	}
}

// Stop waits for the Run goroutine to finish draining.
func (w *Writer) Stop() {
	<-w.doneCh
}

// bootstrapChain loads the last hash written so far (across restarts), so
// the chain continues correctly rather than restarting from GenesisHash
// every time the process restarts. An empty table (or query error, e.g. the
// table not existing yet on first-ever boot) starts a fresh chain.
func (w *Writer) bootstrapChain(ctx context.Context) {
	var h string
	err := w.pool.QueryRow(ctx, `SELECT hash FROM audit_logs ORDER BY seq DESC LIMIT 1`).Scan(&h)
	if err != nil {
		w.lastHash = GenesisHash
		return
	}
	w.lastHash = h
}

// writeBatch inserts a slice of entries using pgx CopyFrom for efficiency,
// chaining each entry's hash to the previous one (ADR-004). lastHash only
// advances after a successful write, so a failed batch can be retried
// (by the caller re-enqueueing, if it chooses to) without forking the chain.
func (w *Writer) writeBatch(ctx context.Context, entries []Entry) error {
	rows := make([][]any, 0, len(entries))
	prevHash := w.lastHash
	for _, e := range entries {
		var metaJSON []byte
		if e.Metadata != nil {
			var err error
			metaJSON, err = json.Marshal(e.Metadata)
			if err != nil {
				metaJSON = nil
			}
		}
		// TIMESTAMPTZ stores microsecond precision; time.Now() carries
		// nanoseconds. Truncate before hashing AND before storing, so the
		// value verify reads back post-round-trip is bit-for-bit what was
		// hashed — otherwise every entry would fail verification.
		createdAt := e.CreatedAt.Truncate(time.Microsecond)
		hash := ComputeChainHash(prevHash, ChainInput{
			ID: e.ID, EventType: e.EventType, EntityType: e.EntityType, EntityID: e.EntityID,
			Actor: e.Actor, MetadataJSON: metaJSON, CreatedAt: createdAt,
		})
		rows = append(rows, []any{
			e.ID, e.EventType, e.EntityType, e.EntityID,
			e.Actor, metaJSON, createdAt, prevHash, hash,
		})
		prevHash = hash
	}

	_, err := w.pool.CopyFrom(
		ctx,
		pgx.Identifier{"audit_logs"},
		[]string{"id", "event_type", "entity_type", "entity_id", "actor", "metadata", "created_at", "prev_hash", "hash"},
		pgx.CopyFromRows(rows),
	)
	if err != nil {
		return err
	}
	w.lastHash = prevHash
	return nil
}
