package queue

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

// kafkaQueue implements Queue using Kafka topics.
//
// Publish produces synchronously (RequireOne acks).
// ConsumeBatch polls the consumer group reader; pending messages are held in
// memory until Ack or Nack is called.
// Ack commits the offset to the broker.
// Nack routes the raw message to the dead-letter topic (<topic>-dlq) then
// commits the offset so the message is not redelivered.
//
// Note: use a single goroutine per kafkaQueue instance. The underlying
// kafka.Reader is not goroutine-safe for concurrent FetchMessage calls.
// Spin up multiple kafkaQueue instances (with distinct consumer group members)
// for parallel processing.
type kafkaQueue struct {
	writer    *kafka.Writer
	reader    *kafka.Reader
	dlqWriter *kafka.Writer

	mu      sync.Mutex
	pending map[string]kafka.Message // msgID → held message
}

// NewKafka returns a Queue backed by Kafka.
//
//   - brokers: comma-separated broker list, e.g. "kafka:9092,kafka2:9092"
//   - topic: event topic, e.g. "abaxus.events"
//   - consumerGroup: Kafka consumer group name, e.g. "abaxus-worker"
func NewKafka(brokers, topic, consumerGroup string) Queue {
	blist := strings.Split(brokers, ",")
	dlqTopic := topic + "-dlq"

	writer := &kafka.Writer{
		Addr:         kafka.TCP(blist...),
		Topic:        topic,
		Balancer:     &kafka.LeastBytes{},
		RequiredAcks: kafka.RequireOne,
		Async:        false, // synchronous — Publish blocks until broker acks
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        blist,
		Topic:          topic,
		GroupID:        consumerGroup,
		MinBytes:       1,
		MaxBytes:       10 << 20, // 10 MB
		CommitInterval: 0,        // manual commits only via CommitMessages
	})

	dlqWriter := &kafka.Writer{
		Addr:         kafka.TCP(blist...),
		Topic:        dlqTopic,
		Balancer:     &kafka.LeastBytes{},
		RequiredAcks: kafka.RequireOne,
		Async:        false,
	}

	return &kafkaQueue{
		writer:    writer,
		reader:    reader,
		dlqWriter: dlqWriter,
		pending:   make(map[string]kafka.Message),
	}
}

func kafkaMsgID(m kafka.Message) string {
	return fmt.Sprintf("%d:%d", m.Partition, m.Offset)
}

func (q *kafkaQueue) Publish(ctx context.Context, eventID string, payload []byte) error {
	return q.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(eventID),
		Value: payload,
	})
}

// PublishBatch writes all items in one produce call.
func (q *kafkaQueue) PublishBatch(ctx context.Context, items []Item) error {
	if len(items) == 0 {
		return nil
	}
	msgs := make([]kafka.Message, len(items))
	for i, it := range items {
		msgs[i] = kafka.Message{Key: []byte(it.EventID), Value: it.Payload}
	}
	return q.writer.WriteMessages(ctx, msgs...)
}

// ConsumeBatch fetches up to n messages. Each fetch uses a 200 ms deadline so
// the worker loop stays responsive when the topic is idle. Returns early (with
// fewer than n messages) when the topic is drained or the parent ctx is done.
func (q *kafkaQueue) ConsumeBatch(ctx context.Context, _ string, n int) ([]Message, error) {
	var msgs []Message
	for i := 0; i < n; i++ {
		fetchCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		km, err := q.reader.FetchMessage(fetchCtx)
		cancel()
		if err != nil {
			// Timeout or parent context cancelled — return whatever we have.
			break
		}
		id := kafkaMsgID(km)
		q.mu.Lock()
		q.pending[id] = km
		q.mu.Unlock()
		msgs = append(msgs, Message{
			ID:      id,
			EventID: string(km.Key),
			Payload: km.Value,
		})
	}
	return msgs, nil
}

func (q *kafkaQueue) Ack(ctx context.Context, id string) error {
	q.mu.Lock()
	km, ok := q.pending[id]
	if ok {
		delete(q.pending, id)
	}
	q.mu.Unlock()
	if !ok {
		return nil
	}
	return q.reader.CommitMessages(ctx, km)
}

// Nack routes the message to the dead-letter topic then commits the offset,
// ensuring the message is not redelivered to this consumer group.
func (q *kafkaQueue) Nack(ctx context.Context, id string) error {
	q.mu.Lock()
	km, ok := q.pending[id]
	if ok {
		delete(q.pending, id)
	}
	q.mu.Unlock()
	if !ok {
		return nil
	}
	// Best-effort DLQ write — if it fails we still commit to avoid poison-pill loops.
	_ = q.dlqWriter.WriteMessages(ctx, kafka.Message{
		Key:   km.Key,
		Value: km.Value,
	})
	return q.reader.CommitMessages(ctx, km)
}

// ResetStale is a no-op for Kafka. Redelivery after worker crashes is handled
// automatically by the consumer group — uncommitted offsets are reassigned on
// the next poll once the session times out.
func (q *kafkaQueue) ResetStale(_ context.Context, _ time.Time) error { return nil }

// Cleanup is a no-op for Kafka. Topic retention is configured on the broker
// via log.retention.ms / log.retention.bytes.
func (q *kafkaQueue) Cleanup(_ context.Context, _ time.Time) error { return nil }

func (q *kafkaQueue) Close() error {
	var errs []string
	if err := q.writer.Close(); err != nil {
		errs = append(errs, "writer: "+err.Error())
	}
	if err := q.reader.Close(); err != nil {
		errs = append(errs, "reader: "+err.Error())
	}
	if err := q.dlqWriter.Close(); err != nil {
		errs = append(errs, "dlq_writer: "+err.Error())
	}
	if len(errs) > 0 {
		return fmt.Errorf("kafka close: %s", strings.Join(errs, "; "))
	}
	return nil
}
