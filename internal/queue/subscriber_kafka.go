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

// Subscribe drives the message loop until ctx is cancelled.
func (s *kafkaSubscriber) Subscribe(ctx context.Context, handler func(ctx context.Context, msg IngestMessage) error) error {
	for {
		if ctx.Err() != nil {
			return nil
		}

		fetchCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		km, err := s.reader.FetchMessage(fetchCtx)
		cancel()

		if err != nil {
			// Timeout or parent ctx done — loop back to check ctx.Err().
			continue
		}

		msg := IngestMessage{
			ID:      fmt.Sprintf("%d:%d", km.Partition, km.Offset),
			Payload: km.Value,
		}

		if handlerErr := handler(ctx, msg); handlerErr != nil {
			// Route to DLQ; best-effort — if DLQ write fails, commit anyway
			// to avoid a poison-pill loop on the main topic.
			_ = s.dlqWriter.WriteMessages(ctx, kafka.Message{
				Key:   km.Key,
				Value: km.Value,
			})
		}

		// Commit offset regardless of handler outcome so the message is not
		// redelivered. Failed messages are available in the DLQ for inspection.
		if commitErr := s.reader.CommitMessages(ctx, km); commitErr != nil && ctx.Err() == nil {
			// Non-fatal: the offset will be re-committed on the next poll cycle.
			_ = commitErr
		}
	}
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
