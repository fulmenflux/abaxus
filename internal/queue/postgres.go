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
