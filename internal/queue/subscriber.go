package queue

import "context"

// IngestMessage is a single event payload received from an external ingest topic.
// The payload is raw JSON matching the domain.EventInput wire format.
type IngestMessage struct {
	// ID is an opaque ack handle (e.g. "partition:offset" for Kafka).
	ID      string
	Payload []byte
}

// Subscriber abstracts subscription to an external event-ingest source.
// Implementations must be safe for a single-goroutine polling loop.
//
// Contract:
//   - Subscribe drives the message loop until ctx is cancelled.
//   - For each message it calls handler(ctx, msg), passing the same ctx so
//     the handler can respect cancellation / deadlines.
//   - If handler returns nil  → the message is acknowledged (offset committed / deleted).
//   - If handler returns err  → the message is nacked (routed to DLQ or left for retry).
//   - Subscribe itself only returns when ctx is done.
type Subscriber interface {
	// Subscribe starts consuming and blocks until ctx is cancelled.
	Subscribe(ctx context.Context, handler func(ctx context.Context, msg IngestMessage) error) error

	// Close releases held resources.
	Close() error
}
