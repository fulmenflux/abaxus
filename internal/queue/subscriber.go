package queue

import "context"

// IngestMessage is a single event payload received from an external ingest topic.
// The payload is raw JSON matching the domain.EventInput wire format.
type IngestMessage struct {
	// ID is an opaque ack handle (e.g. "partition:offset" for Kafka).
	ID      string
	Payload []byte
}

// IngestHandler processes a batch of messages and returns one error per
// message, in order: nil acknowledges it, an error routes it to the DLQ.
type IngestHandler func(ctx context.Context, msgs []IngestMessage) []error

// Subscriber abstracts subscription to an external event-ingest source.
// Implementations must be safe for a single-goroutine polling loop.
//
// Contract:
//   - Subscribe drives the message loop until ctx is cancelled.
//   - It hands the messages it has to handler in batches, in the order of the
//     source, passing the same ctx so the handler can respect cancellation.
//   - Each message whose error is nil is acknowledged; each with an error is
//     routed to the DLQ. Offsets are committed only after handler returns,
//     that is after the events are durably written: delivery is at least
//     once, and a replay is absorbed by the idempotency key.
//   - Subscribe itself only returns when ctx is done.
type Subscriber interface {
	// Subscribe starts consuming and blocks until ctx is cancelled.
	Subscribe(ctx context.Context, handler IngestHandler) error

	// Close releases held resources.
	Close() error
}
