package queue

import (
	"context"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type postgresQueue struct {
	db *pgxpool.Pool
}

// NewPostgres returns a Queue backed by the event_queue PostgreSQL table.
// Items are claimed with SKIP LOCKED and acknowledged via status updates.
// If a worker crashes between ConsumeBatch and Ack/Nack the items remain in
// 'processing' state; they are recovered by ResetStale after QueueClaimDuration.
func NewPostgres(db *pgxpool.Pool) Queue {
	return &postgresQueue{db: db}
}

func (q *postgresQueue) Publish(ctx context.Context, eventID string, payload []byte) error {
	_, err := q.db.Exec(ctx,
		`INSERT INTO event_queue (event_id, payload) VALUES ($1, $2)`,
		eventID, payload,
	)
	return err
}

// PublishBatch inserts all items in one statement (one round trip).
func (q *postgresQueue) PublishBatch(ctx context.Context, items []Item) error {
	if len(items) == 0 {
		return nil
	}
	ids := make([]string, len(items))
	payloads := make([][]byte, len(items))
	for i, it := range items {
		ids[i], payloads[i] = it.EventID, it.Payload
	}
	_, err := q.db.Exec(ctx,
		`INSERT INTO event_queue (event_id, payload)
		 SELECT * FROM unnest($1::text[], $2::jsonb[])`,
		ids, payloads,
	)
	return err
}

// ConsumeTx claims up to n pending messages with FOR UPDATE SKIP LOCKED, runs
// h on them, and deletes them, all in one transaction. The row locks are held
// until commit, so concurrent consumers never see the same message, and a
// crash simply releases the locks: the messages are pending again with no
// stale-claim recovery needed.
func (q *postgresQueue) ConsumeTx(ctx context.Context, n int, h TxHandler) (int, error) {
	tx, err := q.db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx,
		`SELECT id, event_id, payload FROM event_queue
		 WHERE status = 'pending'
		 ORDER BY id
		 LIMIT $1
		 FOR UPDATE SKIP LOCKED`, n)
	if err != nil {
		return 0, err
	}
	var (
		msgs []Message
		ids  []int64
	)
	for rows.Next() {
		var (
			id      int64
			eventID string
			payload []byte
		)
		if err := rows.Scan(&id, &eventID, &payload); err != nil {
			rows.Close()
			return 0, err
		}
		ids = append(ids, id)
		msgs = append(msgs, Message{ID: strconv.FormatInt(id, 10), EventID: eventID, Payload: payload})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(msgs) == 0 {
		return 0, nil
	}

	retain, err := h(ctx, tx, msgs)
	if err != nil {
		return 0, err
	}
	keep := make(map[int64]bool, len(retain))
	for _, r := range retain {
		if n, perr := strconv.ParseInt(r, 10, 64); perr == nil {
			keep[n] = true
		}
	}
	done := ids
	if len(keep) > 0 {
		done = make([]int64, 0, len(ids))
		for _, id := range ids {
			if !keep[id] {
				done = append(done, id)
			}
		}
	}
	if _, err := tx.Exec(ctx, `DELETE FROM event_queue WHERE id = ANY($1)`, done); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(msgs), nil
}

// RecordFailure increments attempts and parks messages that ran out of
// retries in the 'dead' state, where they stay visible instead of vanishing.
func (q *postgresQueue) RecordFailure(ctx context.Context, ids []string, errMsg string, maxAttempts int) (int, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	numeric := make([]int64, 0, len(ids))
	for _, s := range ids {
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			numeric = append(numeric, n)
		}
	}
	var dead int
	err := q.db.QueryRow(ctx,
		`WITH upd AS (
		     UPDATE event_queue
		     SET attempts = attempts + 1,
		         last_error = $2,
		         status = CASE WHEN attempts + 1 >= $3 THEN 'dead' ELSE 'pending' END
		     WHERE id = ANY($1)
		     RETURNING status
		 )
		 SELECT count(*) FILTER (WHERE status = 'dead') FROM upd`,
		numeric, errMsg, maxAttempts,
	).Scan(&dead)
	return dead, err
}

func (q *postgresQueue) ConsumeBatch(ctx context.Context, workerID string, n int) ([]Message, error) {
	rows, err := q.db.Query(ctx,
		`UPDATE event_queue
		 SET status = 'processing', claimed_at = NOW(), worker_id = $1
		 WHERE id IN (
		     SELECT id FROM event_queue
		     WHERE status = 'pending'
		     ORDER BY id
		     LIMIT $2
		     FOR UPDATE SKIP LOCKED
		 )
		 RETURNING id, event_id, payload`,
		workerID, n,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var msgs []Message
	for rows.Next() {
		var (
			id      int64
			eventID string
			payload []byte
		)
		if err := rows.Scan(&id, &eventID, &payload); err != nil {
			continue
		}
		msgs = append(msgs, Message{
			ID:      strconv.FormatInt(id, 10),
			EventID: eventID,
			Payload: payload,
		})
	}
	return msgs, rows.Err()
}

func (q *postgresQueue) Ack(ctx context.Context, id string) error {
	_, err := q.db.Exec(ctx,
		`UPDATE event_queue SET status = 'completed' WHERE id = $1`, id)
	return err
}

func (q *postgresQueue) Nack(ctx context.Context, id string) error {
	_, err := q.db.Exec(ctx,
		`UPDATE event_queue SET status = 'failed' WHERE id = $1`, id)
	return err
}

func (q *postgresQueue) ResetStale(ctx context.Context, before time.Time) error {
	_, err := q.db.Exec(ctx,
		`UPDATE event_queue
		 SET status = 'pending', claimed_at = NULL, worker_id = NULL
		 WHERE status = 'processing' AND claimed_at < $1`, before)
	return err
}

func (q *postgresQueue) Cleanup(ctx context.Context, cutoff time.Time) error {
	_, err := q.db.Exec(ctx,
		`DELETE FROM event_queue
		 WHERE status IN ('completed', 'failed') AND created_at < $1`, cutoff)
	return err
}

func (q *postgresQueue) Close() error { return nil }
