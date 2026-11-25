package eventstore

import (
	"context"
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
// claim by project and hash, aggregate upsert by customer, metric and period),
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
	hashes := make([]string, n)
	eventIDs := make([]string, n)
	payloadHashes := make([]string, n)
	times := make([]time.Time, n)
	for i, e := range evts {
		projects[i], hashes[i], eventIDs[i] = e.ProjectID, KeyHash(e.Source, e.ID), e.ID
		payloadHashes[i], times[i] = e.PayloadHash, e.Time
	}

	claimed := make(map[string]bool, n) // project + "\x00" + hash
	rows, err := tx.Query(ctx,
		`INSERT INTO idempotency_keys (project_id, key_hash, event_id, payload_hash, event_time)
		 SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::timestamptz[]) AS t(p, h, e, ph, et)
		 ORDER BY p, h
		 ON CONFLICT (project_id, key_hash) DO NOTHING
		 RETURNING project_id, key_hash`,
		projects, hashes, eventIDs, payloadHashes, times)
	if err != nil {
		return res, fmt.Errorf("claim idempotency keys: %w", err)
	}
	for rows.Next() {
		var p, h string
		if err := rows.Scan(&p, &h); err != nil {
			rows.Close()
			return res, fmt.Errorf("scan claimed key: %w", err)
		}
		claimed[p+"\x00"+h] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return res, fmt.Errorf("claim idempotency keys: %w", err)
	}

	// The first occurrence of a claimed key is the event that won it.
	var fresh []domain.Event
	won := make(map[string]bool, len(claimed))
	var lost []int // indexes of events that did not win their key
	for i, e := range evts {
		k := e.ProjectID + "\x00" + hashes[i]
		if claimed[k] && !won[k] {
			won[k] = true
			fresh = append(fresh, e)
			res.Outcomes[i] = OutcomeNew
			continue
		}
		lost = append(lost, i)
	}

	// 2. Of those that lost, separate harmless repeats from reused ids that
	//    carry different content.
	if len(lost) > 0 {
		lp := make([]string, len(lost))
		lh := make([]string, len(lost))
		for j, i := range lost {
			lp[j], lh[j] = projects[i], hashes[i]
		}
		existing := make(map[string]string, len(lost))
		erows, err := tx.Query(ctx,
			`SELECT k.project_id, k.key_hash, COALESCE(k.payload_hash, '')
			 FROM idempotency_keys k
			 JOIN unnest($1::text[], $2::text[]) AS q(project_id, key_hash)
			   ON k.project_id = q.project_id AND k.key_hash = q.key_hash`, lp, lh)
		if err != nil {
			return res, fmt.Errorf("read existing keys: %w", err)
		}
		for erows.Next() {
			var p, h, ph string
			if err := erows.Scan(&p, &h, &ph); err != nil {
				erows.Close()
				return res, fmt.Errorf("scan existing key: %w", err)
			}
			existing[p+"\x00"+h] = ph
		}
		erows.Close()
		if err := erows.Err(); err != nil {
			return res, fmt.Errorf("read existing keys: %w", err)
		}
		for _, i := range lost {
			e := evts[i]
			ph, ok := existing[e.ProjectID+"\x00"+hashes[i]]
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
	for i, e := range evts {
		seq[i], id[i], source[i], spec[i] = e.Seq, e.ID, e.Source, e.SpecVersion
		typ[i], subject[i], subID[i] = e.Type, e.Subject, e.Data.SubscriptionID
		value[i] = e.Data.Value.String()
		evTime[i], recv[i] = e.Time, e.ReceivedAt
		props[i] = string(e.Data.Properties)
		project[i] = e.ProjectID
		period[i] = PeriodStart(e)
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
		ON CONFLICT (project_id, source, id, event_time) DO NOTHING
		RETURNING seq
	)`
	args := []any{seq, id, source, spec, typ, subject, subID, value, evTime, recv, props, project, period}

	var inserted int
	switch mode {
	case WriteLive:
		err := tx.QueryRow(ctx, input+`, agg AS (
			INSERT INTO usage_aggregates (customer_id, metric_key, period_start, period_end, agg_value, event_count, updated_at, project_id)
			SELECT i.subject, i.type, i.period_start, i.period_start + interval '1 month',
			       sum(i.value), count(*), now(), min(i.project_id)
			FROM input i JOIN ins ON ins.seq = i.seq
			GROUP BY i.subject, i.type, i.period_start
			ORDER BY i.subject, i.type, i.period_start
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
			USING (SELECT DISTINCT i.project_id, i.subject, i.type, i.period_start FROM input i JOIN ins ON ins.seq = i.seq) d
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

// WriteBatch implements BatchWriter. TimescaleDB accepts the same SQL.
func (s *TimescaleStore) WriteBatch(ctx context.Context, tx pgx.Tx, evts []domain.Event, mode WriteMode) (WriteResult, error) {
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
	hashes := make([]string, len(refs))
	byKey := make(map[string]KeyRef, len(refs))
	for i, r := range refs {
		h := KeyHash(r.Source, r.ID)
		projects[i], hashes[i] = r.ProjectID, h
		byKey[r.ProjectID+"\x00"+h] = r
	}
	rows, err := q.Query(ctx,
		`SELECT k.project_id, k.key_hash, k.event_id, COALESCE(k.payload_hash, '')
		 FROM idempotency_keys k
		 JOIN unnest($1::text[], $2::text[]) AS q(project_id, key_hash)
		   ON k.project_id = q.project_id AND k.key_hash = q.key_hash`, projects, hashes)
	if err != nil {
		return nil, fmt.Errorf("lookup keys: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var p, h, eid, ph string
		if err := rows.Scan(&p, &h, &eid, &ph); err != nil {
			return nil, fmt.Errorf("scan key: %w", err)
		}
		if ref, ok := byKey[p+"\x00"+h]; ok {
			out[ref] = KeyInfo{EventID: eid, PayloadHash: ph}
		}
	}
	return out, rows.Err()
}

// LookupKeys implements KeyLookup.
func (s *PostgresStore) LookupKeys(ctx context.Context, refs []KeyRef) (map[KeyRef]KeyInfo, error) {
	return lookupKeys(ctx, s.db, refs)
}

// LookupKeys implements KeyLookup.
func (s *TimescaleStore) LookupKeys(ctx context.Context, refs []KeyRef) (map[KeyRef]KeyInfo, error) {
	return lookupKeys(ctx, s.db, refs)
}
