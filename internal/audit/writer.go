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
	"strings"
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
	// ProjectID owns the entry. Each project has its own hash chain, so a project can read and verify its
	// own trail without seeing another project's entries.
	ProjectID string
}

// DefaultProject owns entries written without a project (instance-level actions, pre-project data).
const DefaultProject = "proj_default"

// Writer batches audit entries and flushes them to the audit_logs table,
// hash-chaining each entry to the previous one (ADR-004). lastHash is only
// ever touched by the Run goroutine — Writer has exactly one writer, so no
// lock is needed to keep the chain ordered.
type Writer struct {
	pool   *pgxpool.Pool
	log    zerolog.Logger
	ch     chan Entry
	doneCh chan struct{}
	// lastHash is the newest hash of each project's chain; it is only touched by the Run goroutine.
	lastHash map[string]string
}

// New creates a Writer. Call Run in a goroutine and Stop on shutdown.
func New(pool *pgxpool.Pool, log zerolog.Logger) *Writer {
	return &Writer{
		pool:     pool,
		log:      log,
		ch:       make(chan Entry, bufferSize),
		doneCh:   make(chan struct{}),
		lastHash: map[string]string{},
	}
}

// Log enqueues an audit entry. It never blocks: if the buffer is full the entry
// is dropped and a warning is logged.
func (w *Writer) Log(eventType, entityType, entityID string, metadata map[string]any) {
	w.LogProject(DefaultProject, eventType, entityType, entityID, metadata)
}

// LogCtx enqueues an entry for the project the request is scoped to (see middleware.WithProjectID).
// Requests with no project (the master key without X-Project-ID) belong to DefaultProject.
func (w *Writer) LogCtx(ctx context.Context, eventType, entityType, entityID string, metadata map[string]any) {
	w.LogProject(projectFromContext(ctx), eventType, entityType, entityID, metadata)
}

// LogProject enqueues an entry for an explicit project.
func (w *Writer) LogProject(projectID, eventType, entityType, entityID string, metadata map[string]any) {
	w.logEntry(projectID, "system", eventType, entityType, entityID, metadata)
}

// LogAs is like Log but lets callers specify the actor (e.g. an API key ID).
func (w *Writer) LogAs(actor, eventType, entityType, entityID string, metadata map[string]any) {
	w.logEntry(DefaultProject, actor, eventType, entityType, entityID, metadata)
}

func (w *Writer) logEntry(projectID, actor, eventType, entityType, entityID string, metadata map[string]any) {
	if w == nil {
		return
	}
	if actor == "" {
		actor = "system"
	}
	if projectID == "" {
		projectID = DefaultProject
	}
	// Callers pass strings that point into fasthttp's request buffer (c.Params, c.Query, headers). The entry is
	// written later, after the buffer was reused, so every string is copied first.
	projectID, actor = strings.Clone(projectID), strings.Clone(actor)
	eventType, entityType, entityID = strings.Clone(eventType), strings.Clone(entityType), strings.Clone(entityID)
	metadata = cloneMap(metadata)
	e := Entry{
		ProjectID:  projectID,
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

// chainHead returns the newest hash of a project's chain, reading it from the table the first time the
// project is seen (so the chain continues across restarts). A project with no entries starts at GenesisHash.
func (w *Writer) chainHead(ctx context.Context, projectID string) string {
	if h, ok := w.lastHash[projectID]; ok {
		return h
	}
	var h string
	if err := w.pool.QueryRow(ctx, `SELECT hash FROM audit_logs WHERE project_id = $1 ORDER BY seq DESC LIMIT 1`, projectID).Scan(&h); err != nil {
		h = GenesisHash
	}
	w.lastHash[projectID] = h
	return h
}

// writeBatch inserts a slice of entries using pgx CopyFrom for efficiency,
// chaining each entry's hash to the previous one (ADR-004). lastHash only
// advances after a successful write, so a failed batch can be retried
// (by the caller re-enqueueing, if it chooses to) without forking the chain.
func (w *Writer) writeBatch(ctx context.Context, entries []Entry) error {
	rows := make([][]any, 0, len(entries))
	heads := map[string]string{} // working copy: committed to lastHash only after a successful write
	for _, e := range entries {
		prevHash, ok := heads[e.ProjectID]
		if !ok {
			prevHash = w.chainHead(ctx, e.ProjectID)
		}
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
			e.Actor, metaJSON, createdAt, prevHash, hash, e.ProjectID,
		})
		heads[e.ProjectID] = hash
	}

	_, err := w.pool.CopyFrom(
		ctx,
		pgx.Identifier{"audit_logs"},
		[]string{"id", "event_type", "entity_type", "entity_id", "actor", "metadata", "created_at", "prev_hash", "hash", "project_id"},
		pgx.CopyFromRows(rows),
	)
	if err != nil {
		return err
	}
	for p, h := range heads {
		w.lastHash[p] = h
	}
	return nil
}

// cloneMap copies a metadata map, including the strings in it (see logEntry).
func cloneMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[strings.Clone(k)] = cloneValue(v)
	}
	return out
}

func cloneValue(v any) any {
	switch x := v.(type) {
	case string:
		return strings.Clone(x)
	case map[string]any:
		return cloneMap(x)
	case []string:
		out := make([]string, len(x))
		for i, s := range x {
			out[i] = strings.Clone(s)
		}
		return out
	default:
		return v
	}
}
