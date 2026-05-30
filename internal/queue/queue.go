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

// Queue abstracts event transport between ingestion and async processing.
type Queue interface {
	// Publish enqueues an event payload for async processing.
	Publish(ctx context.Context, eventID string, payload []byte) error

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
