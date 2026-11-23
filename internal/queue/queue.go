// Package queue defines the event transport abstraction and its implementations.
//
// Both implementations provide at-least-once delivery. Processing logic must
// be idempotent — the events table uses ON CONFLICT DO NOTHING for this purpose.
//
// Select a backend via the QUEUE_BACKEND environment variable:
//
//	QUEUE_BACKEND=postgres  (default) — backed by the event_queue table
//	QUEUE_BACKEND=kafka     — backed by a Kafka topic; requires KAFKA_BROKERS
package queue

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// Message is a unit of work claimed from the event queue.
type Message struct {
	// ID is an opaque handle used for Ack and Nack.
	// Postgres: stringified event_queue row ID.
	// Kafka: "partition:offset".
	ID      string
	EventID string
	Payload []byte
}

// Item is one payload to publish.
type Item struct {
	EventID string
	Payload []byte
}

// Queue abstracts event transport between ingestion and async processing.
type Queue interface {
	// Publish enqueues an event payload for async processing.
	Publish(ctx context.Context, eventID string, payload []byte) error

	// PublishBatch enqueues several payloads atomically where the backend
	// allows it (one statement for Postgres, one write for Kafka). It is the
	// path the ingest endpoints use: one round trip per request, not per event.
	PublishBatch(ctx context.Context, items []Item) error

	// ConsumeBatch claims up to n pending messages and returns them.
	// The caller must call Ack or Nack for every returned message.
	ConsumeBatch(ctx context.Context, workerID string, n int) ([]Message, error)

	// Ack marks a message as successfully processed.
	Ack(ctx context.Context, id string) error

	// Nack marks a message as failed. For Postgres: sets status='failed'.
	// For Kafka: routes to the dead-letter topic and commits the offset.
	Nack(ctx context.Context, id string) error

	// ResetStale re-queues messages stuck in a processing state longer than
	// the given threshold — used for crash recovery after a worker dies mid-batch.
	// No-op for Kafka (redelivery is handled by consumer group lag).
	ResetStale(ctx context.Context, before time.Time) error

	// Cleanup removes stale completed/failed records older than cutoff.
	// No-op for Kafka (retention is managed by broker configuration).
	Cleanup(ctx context.Context, cutoff time.Time) error

	// Close releases held resources (connections, consumers, producers).
	Close() error
}

// TxHandler processes a claimed batch inside a transaction. Returning an error
// rolls the transaction back, which returns every claimed message to pending.
//
// retain lists ids of messages the handler wants to keep in the queue (for
// example, after marking an undecodable message dead inside tx). Every other
// claimed message is deleted when the transaction commits.
type TxHandler func(ctx context.Context, tx pgx.Tx, msgs []Message) (retain []string, err error)

// TxConsumer is implemented by queues that live in the same database as the
// event store. Claiming, processing and removing a batch happen in ONE
// transaction, so an event can never be stored without being counted, nor
// counted twice, whatever fails and wherever. Kafka cannot offer this and
// uses the Queue methods instead.
type TxConsumer interface {
	// ConsumeTx claims up to n pending messages, runs h on them, and removes
	// them in the same transaction. It returns the number processed (0 when
	// the queue is empty).
	ConsumeTx(ctx context.Context, n int, h TxHandler) (int, error)

	// RecordFailure counts a failed attempt for the given message ids and moves
	// those that reached maxAttempts to the dead state. It runs outside the
	// failed transaction. Dead messages are kept for inspection.
	RecordFailure(ctx context.Context, ids []string, errMsg string, maxAttempts int) (dead int, err error)
}
