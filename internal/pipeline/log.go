// Package pipeline is the log-first ingest path of tier M (ADR-019 to ADR-021).
//
//	gateway --> raw log --> dedup stage --> accepted log --> sink --> PostgreSQL
//	 (REST)    keyed by    key store         keyed by        (events and
//	           identity    decides           customer         aggregates)
//	                          \--> anomalies log --> sink (ingest_anomalies)
//
// The log is any Kafka-compatible broker; Redpanda is the reference. Three
// guarantees hold the design together:
//
//   - An acknowledged event is durable: the gateway answers after the broker
//     confirmed the write to every in-sync replica (acks=all).
//   - An identity is decided once: all copies of it reach one raw partition,
//     one dedup owner, one key store. The store commits keys and consumed
//     offset together, so a restart replays to the same verdicts.
//   - Counting is idempotent: the sink writes through the same key claim as
//     direct mode, so an event delivered twice by a crash replay is counted
//     once. The stages between are at-least-once; the effect is exactly-once.
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/segmentio/kafka-go"
)

// Topics are the three logs of the pipeline.
type Topics struct {
	Raw       string // keyed by project + identity
	Accepted  string // keyed by project + customer
	Anomalies string // conflicts and undecodable records
	Dead      string // records the sink could not write after repeated attempts
}

// NewTopics derives the topic names from a prefix (default "abaxus").
func NewTopics(prefix string) Topics {
	if prefix == "" {
		prefix = "abaxus"
	}
	return Topics{
		Raw:       prefix + ".raw",
		Accepted:  prefix + ".accepted",
		Anomalies: prefix + ".anomalies",
		Dead:      prefix + ".dead",
	}
}

// Defaults for topic creation.
const (
	DefaultPartitions  = 8
	DefaultReplication = 1
)

// EnsureTopics creates the topics that do not exist yet. It is safe to call
// from every process at start-up.
func EnsureTopics(ctx context.Context, cfg config.PipelineConfig) (Topics, error) {
	t := NewTopics(cfg.TopicPrefix)
	parts, repl := cfg.Partitions, cfg.Replication
	if parts <= 0 {
		parts = DefaultPartitions
	}
	if repl <= 0 {
		repl = DefaultReplication
	}
	brokers := splitBrokers(cfg.Brokers)
	if len(brokers) == 0 {
		return t, errors.New("pipeline: no brokers configured")
	}
	var lastErr error
	// A broker that has just started refuses for a few seconds.
	for attempt := 0; attempt < 30; attempt++ {
		if err := createTopics(ctx, brokers[0], t, parts, repl); err == nil {
			return t, nil
		} else {
			lastErr = err
		}
		select {
		case <-ctx.Done():
			return t, ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return t, fmt.Errorf("pipeline: create topics: %w", lastErr)
}

func createTopics(ctx context.Context, broker string, t Topics, parts, repl int) error {
	c := &kafka.Client{Addr: kafka.TCP(broker), Timeout: 10 * time.Second}
	// With three or more replicas an acknowledgement must mean at least two of
	// them have the record, or "durable in the log" would be a single disk.
	var entries []kafka.ConfigEntry
	if repl >= 3 {
		entries = []kafka.ConfigEntry{{ConfigName: "min.insync.replicas", ConfigValue: "2"}}
	}
	// The dead and anomalies topics are low volume.
	cfgs := []kafka.TopicConfig{
		{Topic: t.Raw, NumPartitions: parts, ReplicationFactor: repl, ConfigEntries: entries},
		{Topic: t.Accepted, NumPartitions: parts, ReplicationFactor: repl, ConfigEntries: entries},
		{Topic: t.Anomalies, NumPartitions: 1, ReplicationFactor: repl, ConfigEntries: entries},
		{Topic: t.Dead, NumPartitions: 1, ReplicationFactor: repl, ConfigEntries: entries},
	}
	resp, err := c.CreateTopics(ctx, &kafka.CreateTopicsRequest{Topics: cfgs})
	if err != nil {
		return err
	}
	for topic, terr := range resp.Errors {
		if terr != nil && !errors.Is(terr, kafka.TopicAlreadyExists) {
			return fmt.Errorf("topic %s: %w", topic, terr)
		}
	}
	return nil
}

// PartitionCount returns how many partitions a topic has.
func PartitionCount(ctx context.Context, brokers, topic string) (int, error) {
	bl := splitBrokers(brokers)
	if len(bl) == 0 {
		return 0, errors.New("pipeline: no brokers configured")
	}
	c := &kafka.Client{Addr: kafka.TCP(bl[0]), Timeout: 10 * time.Second}
	resp, err := c.Metadata(ctx, &kafka.MetadataRequest{Topics: []string{topic}})
	if err != nil {
		return 0, err
	}
	for _, t := range resp.Topics {
		if t.Name == topic {
			if t.Error != nil {
				return 0, t.Error
			}
			return len(t.Partitions), nil
		}
	}
	return 0, fmt.Errorf("topic %s not found", topic)
}

// newWriter returns a producer for one topic. Messages with the same key go
// to the same partition (FNV hash of the key), WriteMessages returns after the
// broker acknowledged every in-sync replica, and concurrent callers share
// batches, so a burst of requests costs one broker round trip.
func newWriter(brokers, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr:                   kafka.TCP(splitBrokers(brokers)...),
		Topic:                  topic,
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireAll,
		BatchTimeout:           2 * time.Millisecond,
		BatchSize:              4000,
		BatchBytes:             16 << 20,
		Compression:            kafka.Lz4,
		AllowAutoTopicCreation: false,
		MaxAttempts:            10,
	}
}

func splitBrokers(s string) []string {
	var out []string
	for _, b := range strings.Split(s, ",") {
		if b = strings.TrimSpace(b); b != "" {
			out = append(out, b)
		}
	}
	return out
}

// ParsePartitions parses "0-3,6" into [0 1 2 3 6]. An empty string returns
// all of 0..total-1.
func ParsePartitions(spec string, total int) ([]int, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		all := make([]int, total)
		for i := range all {
			all[i] = i
		}
		return all, nil
	}
	seen := map[int]bool{}
	var out []int
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		lo, hi := part, part
		if i := strings.Index(part, "-"); i > 0 {
			lo, hi = part[:i], part[i+1:]
		}
		a, err1 := strconv.Atoi(lo)
		b, err2 := strconv.Atoi(hi)
		if err1 != nil || err2 != nil || a < 0 || b < a || b >= total {
			return nil, fmt.Errorf("bad partition spec %q (topic has %d partitions)", part, total)
		}
		for p := a; p <= b; p++ {
			if !seen[p] {
				seen[p] = true
				out = append(out, p)
			}
		}
	}
	return out, nil
}
