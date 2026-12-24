package pipeline

import (
	"context"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
)

type kafkaMessage = kafka.Message

// fetchPartition returns the records now in a partition, from the first.
func fetchPartition(t *testing.T, brokers, topic string, p int) []kafka.Message {
	t.Helper()
	conn, err := kafka.DialLeader(context.Background(), "tcp", splitBrokers(brokers)[0], topic, p)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	_, hi, err := conn.ReadOffsets()
	require.NoError(t, err)
	r := kafka.NewReader(kafka.ReaderConfig{Brokers: splitBrokers(brokers), Topic: topic, Partition: p,
		MinBytes: 1, MaxBytes: 16 << 20, MaxWait: 50 * time.Millisecond})
	defer func() { _ = r.Close() }()
	var out []kafka.Message
	for int64(len(out)) < hi {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		m, err := r.ReadMessage(ctx)
		cancel()
		require.NoError(t, err)
		out = append(out, m)
	}
	return out
}
