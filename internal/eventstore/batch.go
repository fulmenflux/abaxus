package eventstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/jackc/pgx/v5"
)

// WriteMode selects what happens to usage aggregates when a batch is stored.
type WriteMode int

const (
	// WriteLive increments the materialised aggregates for every new event.
	WriteLive WriteMode = iota
	// WriteBackfill stores events and invalidates the affected aggregates so
	// they are recomputed from the full event set (historical data may land in
	// periods whose aggregate was never materialised).
	WriteBackfill
)

// Conflict is an event whose id was already used with different content.
type Conflict struct {
	ProjectID string
	Source    string
	EventID   string
	Existing  string // payload hash stored with the key
	Incoming  string // payload hash of the rejected event
}

// Outcome is what happened to one event of a batch.
type Outcome int

const (
	// OutcomeNew means the event won its key and was stored.
	OutcomeNew Outcome = iota
	// OutcomeDuplicate means the key already existed with the same content.
	OutcomeDuplicate
	// OutcomeConflict means the key already existed with different content.
	OutcomeConflict
)

// WriteResult reports what a batch did.
type WriteResult struct {
	Outcomes   []Outcome  // one per input event, in input order
	Inserted   int        // events stored (each counted exactly once)
	Duplicates int        // events whose key already existed with the same content
	Conflicts  []Conflict // events whose key existed with different content
}

// KeyRef identifies an event within a project.
type KeyRef struct {
	ProjectID string
	Source    string
	ID        string
}

// KeyInfo is what the idempotency table holds for a key.
type KeyInfo struct {
	EventID     string
	PayloadHash string
}

// KeyLookup answers, read-only and set-based, which keys already exist. It
// lets the ingest endpoints tell a producer "duplicate" or "conflict"
// immediately. The answer is advisory: the authoritative decision is made by
// WriteBatch when the event is stored.
type KeyLookup interface {
	LookupKeys(ctx context.Context, refs []KeyRef) (map[KeyRef]KeyInfo, error)
}

// BatchWriter stores a batch of events inside a caller-supplied transaction.
//
// It is the single place where "is this event new?" is decided: the
// (project_id, key_hash) primary key of idempotency_keys is the arbiter, and
// the key, the event row and the aggregate update commit together or not at
// all. Two events with the same identity can never both be counted, however
// they race, whichever channel they arrived on, and whatever timestamp they
// carry.
//
// Stores that cannot join a Postgres transaction (ClickHouse) do not implement
// it and keep the older per-event path.
type BatchWriter interface {
	WriteBatch(ctx context.Context, tx pgx.Tx, evts []domain.Event, mode WriteMode) (WriteResult, error)
}

// KeyHash is the idempotency identity of an event within a project: the
// CloudEvents (source, id) pair. The ingest channel is not part of it.
func KeyHash(source, id string) string {
	return idgen.HashKey(source + "\x1f" + id)
}

// IdentityKey is the 16-byte identity of an event inside a project: what the
// idempotency key table stores and what the log pipeline partitions by.
func IdentityKey(source, id string) []byte { return keyBytes(source, id) }

// AppendIdentityKey appends the IdentityKey of (source, id) to dst. Callers
// that build a longer key around it (the log key, the gateway hint) use it to
// avoid a separate allocation for the 16 bytes.
func AppendIdentityKey(dst []byte, source, id string) []byte {
	k := identity(source, id)
	return append(dst, k[:]...)
}

// keyBytes is the stored form of KeyHash: the first 16 bytes of the same
// SHA-256 (128 bits; the chance of two identities colliding among 10^13 keys is
// about 10^-13, and a collision with different content is still reported as a
// conflict). Half the size of the hex text, so the key index is a quarter of
// what it was (ADR-020).
func keyBytes(source, id string) []byte {
	k := identity(source, id)
	return k[:]
}

// identity computes the key by value. The hashed input is built in a stack
// buffer (no string concatenation), so nothing is allocated here; keyBytes
// allocates only the 16 bytes it returns, and AppendIdentityKey nothing beyond
// what dst needs.
func identity(source, id string) [16]byte {
	var stack [256]byte
	in := append(append(append(stack[:0], source...), 0x1f), id...)
	h := sha256.Sum256(in)
	return [16]byte(h[:16])
}

// storedKey maps a KeyHash string to its stored form. A string that is not the
// hex of a SHA-256 (only tests and foreign callers pass those) is hashed.
func storedKey(keyHash string) []byte {
	if len(keyHash) == 64 {
		if b, err := hex.DecodeString(keyHash); err == nil {
			return b[:16]
		}
	}
	h := sha256.Sum256([]byte(keyHash))
	return h[:16]
}

// hashBytes decodes a stored hex payload hash. Empty or malformed input gives
// nil (the key predates payload hashing).
func hashBytes(hexHash string) []byte {
	if hexHash == "" {
		return nil
	}
	b, err := hex.DecodeString(hexHash)
	if err != nil {
		return nil
	}
	return b
}

// PeriodStart is the first instant of the billing month an event aggregates
// into. The route_to_next_period late-event policy overrides it without
// touching the event's own time.
func PeriodStart(e domain.Event) time.Time {
	if e.AggregationPeriodOverride != nil {
		return *e.AggregationPeriodOverride
	}
	t := e.Time.UTC()
	return time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
}

// writeBatch is the shared Postgres-family implementation (plain Postgres and
// TimescaleDB speak the same SQL here).
//
// Concurrent workers write overlapping keys and aggregate rows. Every
// statement that takes row locks therefore inserts in a fixed order (key
// claim by project and hash, aggregate upsert by project, customer, metric and
// period: the primary key order),
// which makes lock waits queue up instead of forming deadlock cycles.
func writeBatch(ctx context.Context, tx pgx.Tx, evts []domain.Event, mode WriteMode) (WriteResult, error) {
	var res WriteResult
	if len(evts) == 0 {
		return res, nil
	}
	res.Outcomes = make([]Outcome, len(evts))

	// 1. Claim keys. Rows returned are the events that are new; everything else
	//    already exists (or repeats an earlier row of this same batch).
	n := len(evts)
	projects := make([]string, n)
	hashes := make([][]byte, n)
	eventIDs := make([]string, n)
	payloadHashes := make([][]byte, n)
	times := make([]time.Time, n)
	for i := range evts {
		e := &evts[i]
		projects[i], hashes[i], eventIDs[i] = e.ProjectID, keyBytes(e.Source, e.ID), e.ID
		payloadHashes[i], times[i] = hashBytes(e.PayloadHash), e.Time
	}

	// The input position (ord) breaks ties between equal keys, so when one batch
	// holds the same identity twice the row inserted, and therefore the stored
	// payload hash, is the first occurrence: the same one the loop below reports
	// as new. Sorting by (p, h) alone left that choice to the sort.
	claimed := make(map[string]bool, n) // project + "\x00" + hash
	rows, err := tx.Query(ctx,
		`INSERT INTO idempotency_keys (project_id, key_hash, event_id, payload_hash, event_time)
		 SELECT p, h, e, ph, et
		 FROM unnest($1::text[], $2::bytea[], $3::text[], $4::bytea[], $5::timestamptz[])
		      WITH ORDINALITY AS t(p, h, e, ph, et, ord)
		 ORDER BY p, h, ord
		 ON CONFLICT (project_id, key_hash) DO NOTHING
		 RETURNING project_id, key_hash`,
		projects, hashes, eventIDs, payloadHashes, times)
	if err != nil {
		return res, fmt.Errorf("claim idempotency keys: %w", err)
	}
	for rows.Next() {
		var p string
		var h []byte
		if err := rows.Scan(&p, &h); err != nil {
			rows.Close()
			return res, fmt.Errorf("scan claimed key: %w", err)
		}
		claimed[p+"\x00"+string(h)] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return res, fmt.Errorf("claim idempotency keys: %w", err)
	}

	// The first occurrence of a claimed key is the event that won it.
	fresh := make([]domain.Event, 0, len(claimed))
	won := make(map[string]bool, len(claimed))
	var lost []int // indexes of events that did not win their key
	for i := range evts {
		k := evts[i].ProjectID + "\x00" + string(hashes[i])
		if claimed[k] && !won[k] {
			won[k] = true
			fresh = append(fresh, evts[i])
			res.Outcomes[i] = OutcomeNew
			continue
		}
		lost = append(lost, i)
	}

	// 2. Of those that lost, separate harmless repeats from reused ids that
	//    carry different content.
	if len(lost) > 0 {
		lp := make([]string, len(lost))
		lh := make([][]byte, len(lost))
		for j, i := range lost {
			lp[j], lh[j] = projects[i], hashes[i]
		}
		existing := make(map[string]string, len(lost))
		erows, err := tx.Query(ctx,
			`SELECT k.project_id, k.key_hash, k.payload_hash
			 FROM idempotency_keys k
			 JOIN unnest($1::text[], $2::bytea[]) AS q(project_id, key_hash)
			   ON k.project_id = q.project_id AND k.key_hash = q.key_hash`, lp, lh)
		if err != nil {
			return res, fmt.Errorf("read existing keys: %w", err)
		}
		for erows.Next() {
			var p string
			var h, ph []byte
			if err := erows.Scan(&p, &h, &ph); err != nil {
				erows.Close()
				return res, fmt.Errorf("scan existing key: %w", err)
			}
			existing[p+"\x00"+string(h)] = hex.EncodeToString(ph)
		}
		erows.Close()
		if err := erows.Err(); err != nil {
			return res, fmt.Errorf("read existing keys: %w", err)
		}
		for _, i := range lost {
			e := &evts[i]
			ph, ok := existing[e.ProjectID+"\x00"+string(hashes[i])]
			// An empty stored hash means the key predates payload hashing: treat as a repeat.
			if ok && ph != "" && e.PayloadHash != "" && ph != e.PayloadHash {
				res.Conflicts = append(res.Conflicts, Conflict{
					ProjectID: e.ProjectID, Source: e.Source, EventID: e.ID, Existing: ph, Incoming: e.PayloadHash,
				})
				res.Outcomes[i] = OutcomeConflict
				continue
			}
			res.Outcomes[i] = OutcomeDuplicate
			res.Duplicates++
		}
		if err := recordConflicts(ctx, tx, evts, lost, res.Conflicts); err != nil {
			return res, err
		}
	}
	if len(fresh) == 0 {
		return res, nil
	}

	// 3. Store the new events (and, live, fold them into the aggregates) in a
	//    single statement.
	inserted, err := insertEvents(ctx, tx, fresh, mode)
	if err != nil {
		return res, err
	}
	res.Inserted = inserted
	return res, nil
}

func insertEvents(ctx context.Context, tx pgx.Tx, evts []domain.Event, mode WriteMode) (int, error) {
	n := len(evts)
	seq := make([]string, n)
	id := make([]string, n)
	source := make([]string, n)
	spec := make([]string, n)
	typ := make([]string, n)
	subject := make([]string, n)
	subID := make([]string, n)
	value := make([]string, n)
	evTime := make([]time.Time, n)
	recv := make([]time.Time, n)
	props := make([]string, n)
	project := make([]string, n)
	period := make([]time.Time, n)
	for i := range evts {
		e := &evts[i]
		seq[i], id[i], source[i], spec[i] = e.Seq, e.ID, e.Source, e.SpecVersion
		typ[i], subject[i], subID[i] = e.Type, e.Subject, e.Data.SubscriptionID
		value[i] = e.Data.Value.String()
		evTime[i], recv[i] = e.Time, e.ReceivedAt
		props[i] = string(e.Data.Properties)
		project[i] = e.ProjectID
		period[i] = PeriodStart(*e)
	}

	const input = `WITH input AS (
		SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[],
		                     $8::numeric[], $9::timestamptz[], $10::timestamptz[], $11::text[], $12::text[], $13::timestamptz[])
		AS t(seq, id, source, specversion, type, subject, subscription_id, value, event_time, received_at, properties, project_id, period_start)
	), ins AS (
		INSERT INTO events (seq, id, source, specversion, type, subject, subscription_id, value, event_time, received_at, properties, project_id)
		SELECT seq, id, source, specversion, type, subject, subscription_id, value, event_time, received_at,
		       NULLIF(properties, '')::jsonb, project_id
		FROM input
		RETURNING 1
	)`
	args := []any{seq, id, source, spec, typ, subject, subID, value, evTime, recv, props, project, period}

	var inserted int
	switch mode {
	case WriteLive:
		err := tx.QueryRow(ctx, input+`, agg AS (
			INSERT INTO usage_aggregates (customer_id, metric_key, period_start, period_end, agg_value, event_count, updated_at, project_id)
			SELECT i.subject, i.type, i.period_start, i.period_start + interval '1 month',
			       sum(i.value), count(*), now(), i.project_id
			FROM input i
			GROUP BY i.project_id, i.subject, i.type, i.period_start
			ORDER BY i.project_id, i.subject, i.type, i.period_start
			ON CONFLICT (project_id, customer_id, metric_key, period_start) DO UPDATE
			SET agg_value   = usage_aggregates.agg_value + EXCLUDED.agg_value,
			    event_count = usage_aggregates.event_count + EXCLUDED.event_count,
			    updated_at  = now()
			RETURNING 1
		)
		SELECT (SELECT count(*) FROM ins), (SELECT count(*) FROM agg)`, args...).Scan(&inserted, new(int))
		if err != nil {
			return 0, fmt.Errorf("insert events and aggregates: %w", err)
		}
	case WriteBackfill:
		err := tx.QueryRow(ctx, input+`, inv AS (
			DELETE FROM usage_aggregates ua
			USING (SELECT DISTINCT i.project_id, i.subject, i.type, i.period_start FROM input i) d
			WHERE ua.project_id = d.project_id AND ua.customer_id = d.subject AND ua.metric_key = d.type AND ua.period_start = d.period_start
			RETURNING 1
		)
		SELECT (SELECT count(*) FROM ins), (SELECT count(*) FROM inv)`, args...).Scan(&inserted, new(int))
		if err != nil {
			return 0, fmt.Errorf("insert backfill events: %w", err)
		}
	default:
		return 0, fmt.Errorf("unknown write mode %d", mode)
	}
	return inserted, nil
}

func recordConflicts(ctx context.Context, tx pgx.Tx, evts []domain.Event, lost []int, conflicts []Conflict) error {
	if len(conflicts) == 0 {
		return nil
	}
	byKey := make(map[string]domain.Event, len(lost))
	for _, i := range lost {
		byKey[evts[i].ProjectID+"\x00"+evts[i].Source+"\x00"+evts[i].ID] = evts[i]
	}
	n := len(conflicts)
	project := make([]string, n)
	source := make([]string, n)
	eventID := make([]string, n)
	existing := make([]string, n)
	incoming := make([]string, n)
	payload := make([][]byte, n)
	for i, c := range conflicts {
		project[i], source[i], eventID[i], existing[i], incoming[i] = c.ProjectID, c.Source, c.EventID, c.Existing, c.Incoming
		b, err := json.Marshal(byKey[c.ProjectID+"\x00"+c.Source+"\x00"+c.EventID])
		if err != nil {
			return fmt.Errorf("marshal conflicting event: %w", err)
		}
		payload[i] = b
	}
	_, err := tx.Exec(ctx,
		`INSERT INTO ingest_anomalies (project_id, source, event_id, kind, existing_hash, incoming_hash, payload)
		 SELECT p, s, e, 'payload_conflict', x, y, z
		 FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::jsonb[]) AS t(p, s, e, x, y, z)`,
		project, source, eventID, existing, incoming, payload)
	if err != nil {
		return fmt.Errorf("record ingest anomalies: %w", err)
	}
	return nil
}

// WriteBatch implements BatchWriter.
func (s *PostgresStore) WriteBatch(ctx context.Context, tx pgx.Tx, evts []domain.Event, mode WriteMode) (WriteResult, error) {
	return writeBatch(ctx, tx, evts, mode)
}

// LookupKeys implements KeyLookup with one query for the whole set.
func lookupKeys(ctx context.Context, q interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}, refs []KeyRef) (map[KeyRef]KeyInfo, error) {
	out := make(map[KeyRef]KeyInfo, len(refs))
	if len(refs) == 0 {
		return out, nil
	}
	projects := make([]string, len(refs))
	hashes := make([][]byte, len(refs))
	byKey := make(map[string]KeyRef, len(refs))
	for i, r := range refs {
		h := keyBytes(r.Source, r.ID)
		projects[i], hashes[i] = r.ProjectID, h
		byKey[r.ProjectID+"\x00"+string(h)] = r
	}
	rows, err := q.Query(ctx,
		`SELECT k.project_id, k.key_hash, k.event_id, k.payload_hash
		 FROM idempotency_keys k
		 JOIN unnest($1::text[], $2::bytea[]) AS q(project_id, key_hash)
		   ON k.project_id = q.project_id AND k.key_hash = q.key_hash`, projects, hashes)
	if err != nil {
		return nil, fmt.Errorf("lookup keys: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var p, eid string
		var h, ph []byte
		if err := rows.Scan(&p, &h, &eid, &ph); err != nil {
			return nil, fmt.Errorf("scan key: %w", err)
		}
		if ref, ok := byKey[p+"\x00"+string(h)]; ok {
			out[ref] = KeyInfo{EventID: eid, PayloadHash: hex.EncodeToString(ph)}
		}
	}
	return out, rows.Err()
}

// LookupKeys implements KeyLookup.
func (s *PostgresStore) LookupKeys(ctx context.Context, refs []KeyRef) (map[KeyRef]KeyInfo, error) {
	return lookupKeys(ctx, s.db, refs)
}

// ingestOne is the single-event path used by queues and callers that cannot
// join a batch transaction. Because events carries no unique key (ADR-020), it
// claims the idempotency key first and stores the event only if it won, in one
// transaction. It returns false for a repeat. The aggregate is the caller's
// concern (UpsertAggregate), as before.
func ingestOne(ctx context.Context, db interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}, evt domain.Event) (bool, error) {
	return ingestOneThen(ctx, db, evt, nil)
}

// ingestOneThen is ingestOne with a step run after the event is stored and
// before the transaction commits; a failing step rolls the event back.
func ingestOneThen(ctx context.Context, db interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}, evt domain.Event, beforeCommit func() error) (bool, error) {
	tx, err := db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	tag, err := tx.Exec(ctx,
		`INSERT INTO idempotency_keys (project_id, key_hash, event_id, payload_hash, event_time)
		 VALUES ($1, $2, $3, $4, $5) ON CONFLICT (project_id, key_hash) DO NOTHING`,
		evt.ProjectID, keyBytes(evt.Source, evt.ID), evt.ID, hashBytes(evt.PayloadHash), evt.Time)
	if err != nil {
		return false, fmt.Errorf("claim idempotency key: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO events
		 (seq, id, source, specversion, type, subject, subscription_id, value, event_time, received_at, properties, project_id)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
		evt.Seq, evt.ID, evt.Source, evt.SpecVersion, evt.Type, evt.Subject,
		evt.Data.SubscriptionID, evt.Data.Value, evt.Time, evt.ReceivedAt, evt.Data.Properties, evt.ProjectID); err != nil {
		return false, err
	}
	if beforeCommit != nil {
		if err := beforeCommit(); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}
