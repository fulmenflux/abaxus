package queue

import "context"

// noopSubscriber is used when no external ingest topic is configured.
// Subscribe blocks until ctx is cancelled and never delivers any messages.
type noopSubscriber struct{}

// NewNoopSubscriber returns a Subscriber that does nothing.
func NewNoopSubscriber() Subscriber {
	return &noopSubscriber{}
}

func (s *noopSubscriber) Subscribe(ctx context.Context, _ func(context.Context, IngestMessage) error) error {
	<-ctx.Done()
	return nil
}

func (s *noopSubscriber) Close() error { return nil }
