package queue

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

// kafkaSubscriber implements Subscriber backed by a Kafka consumer group.
//
// Each call to Subscribe reads messages in a tight loop, invoking handler for
// each one. A successful handler return commits the offset; an error routes the
// raw message to <topic>-dlq and commits the offset so the message is not
// redelivered.
//
// Use a dedicated consumer group (KafkaIngestConsumerGroup) that is separate
// from the internal processing consumer group so ingest and aggregate workers
// do not compete for the same offsets.
type kafkaSubscriber struct {
	reader    *kafka.Reader
	dlqWriter *kafka.Writer
}

// NewKafkaSubscriber returns a Subscriber that consumes from topic using the
// given consumer group. brokers is a comma-separated list of broker addresses.
func NewKafkaSubscriber(brokers, topic, consumerGroup string) Subscriber {
	blist := strings.Split(brokers, ",")
	dlqTopic := topic + "-dlq"

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        blist,
		Topic:          topic,
		GroupID:        consumerGroup,
		MinBytes:       1,
		MaxBytes:       10 << 20, // 10 MB
		MaxWait:        200 * time.Millisecond,
		CommitInterval: 0, // manual commits only
	})

	dlqWriter := &kafka.Writer{
		Addr:         kafka.TCP(blist...),
		Topic:        dlqTopic,
		Balancer:     &kafka.LeastBytes{},
		RequiredAcks: kafka.RequireOne,
		Async:        false,
	}

	return &kafkaSubscriber{reader: reader, dlqWriter: dlqWriter}
}

const (
	// kafkaMaxBatch is the most messages handed to the handler at once: one
	// IngestBatch call and one offset commit for all of them.
	kafkaMaxBatch = 500
	// kafkaLinger is how long a batch waits for more messages after the
	// first. Messages already buffered by the reader arrive at once, so a
	// busy topic fills batches, and a quiet one adds at most this latency.
	kafkaLinger = 10 * time.Millisecond
)

// Subscribe drives the message loop until ctx is cancelled.
//
// It used to fetch, ingest and commit one message at a time, so one
// consumer paid a group-commit wait and a broker round trip per event (audit
// R-05). It now collects up to kafkaMaxBatch messages, hands them to handler
// in one call and commits once, after handler has returned.
func (s *kafkaSubscriber) Subscribe(ctx context.Context, handler IngestHandler) error {
	batch := make([]kafka.Message, 0, kafkaMaxBatch)
	msgs := make([]IngestMessage, 0, kafkaMaxBatch)
	for {
		if ctx.Err() != nil {
			return nil
		}
		batch = s.fetchBatch(ctx, batch[:0])
		if len(batch) == 0 {
			continue // timeout or ctx done: loop back to check ctx.Err()
		}

		msgs = msgs[:0]
		for _, km := range batch {
			msgs = append(msgs, IngestMessage{
				ID:      fmt.Sprintf("%d:%d", km.Partition, km.Offset),
				Payload: km.Value,
			})
		}
		errs := handler(ctx, msgs)
		for i, km := range batch {
			if i < len(errs) && errs[i] != nil {
				// Route to DLQ; best-effort — if the DLQ write fails, commit
				// anyway to avoid a poison-pill loop on the main topic.
				_ = s.dlqWriter.WriteMessages(ctx, kafka.Message{Key: km.Key, Value: km.Value})
			}
		}

		// Commit offsets regardless of handler outcome so messages are not
		// redelivered. Failed messages are available in the DLQ for inspection.
		if commitErr := s.reader.CommitMessages(ctx, batch...); commitErr != nil && ctx.Err() == nil {
			// Non-fatal: the offsets are committed with the next batch.
			_ = commitErr
		}
	}
}

// fetchBatch waits up to 500 ms for a first message, then takes what arrives
// within kafkaLinger, up to kafkaMaxBatch messages.
func (s *kafkaSubscriber) fetchBatch(ctx context.Context, batch []kafka.Message) []kafka.Message {
	first, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	km, err := s.reader.FetchMessage(first)
	cancel()
	if err != nil {
		return batch
	}
	batch = append(batch, km)
	linger, cancel := context.WithTimeout(ctx, kafkaLinger)
	defer cancel()
	for len(batch) < kafkaMaxBatch {
		km, err := s.reader.FetchMessage(linger)
		if err != nil {
			break
		}
		batch = append(batch, km)
	}
	return batch
}

// Close releases the reader and DLQ writer.
func (s *kafkaSubscriber) Close() error {
	var errs []string
	if err := s.reader.Close(); err != nil {
		errs = append(errs, "reader: "+err.Error())
	}
	if err := s.dlqWriter.Close(); err != nil {
		errs = append(errs, "dlq_writer: "+err.Error())
	}
	if len(errs) > 0 {
		return fmt.Errorf("kafka subscriber close: %s", strings.Join(errs, "; "))
	}
	return nil
}
