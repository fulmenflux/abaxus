package pipeline

import (
	"bytes"
	"context"
	"fmt"

	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/segmentio/kafka-go"
)

// Gateway writes validated events to the raw log. It holds no state about
// events and touches no database: any number of gateways can run side by side.
type Gateway struct {
	raw    *kafka.Writer
	format string
}

// NewGateway returns a gateway for the configured raw topic. It writes records
// in cfg.RecordFormat; every reader accepts both formats.
func NewGateway(cfg config.PipelineConfig, t Topics) *Gateway {
	return &Gateway{raw: newWriter(cfg.Brokers, t.Raw), format: cfg.RecordFormat}
}

// Close releases the producer.
func (g *Gateway) Close() error { return g.raw.Close() }

// RawKey is the log key of an event: project and identity. Every copy of the
// same identity has the same key, so it lands in the same partition and meets
// the same key store.
func RawKey(projectID, source, id string) []byte {
	k := make([]byte, 0, len(projectID)+1+16)
	k = append(k, projectID...)
	k = append(k, 0)
	return eventstore.AppendIdentityKey(k, source, id)
}

// Publish writes the events and returns when the broker has them on every
// in-sync replica. On error nothing may be assumed about which events were
// written: the caller reports failure and the producer retries, which the
// dedup stage absorbs.
func (g *Gateway) Publish(ctx context.Context, evts []domain.Event) error {
	if len(evts) == 0 {
		return nil
	}
	msgs := make([]kafka.Message, len(evts))
	for i := range evts {
		m, err := RawMessage(&evts[i], g.format)
		if err != nil {
			return err
		}
		msgs[i] = m
	}
	return g.raw.WriteMessages(ctx, msgs...)
}

// Header names of a raw record. The dedup stage decides from the key and these
// two headers alone, so it never parses the event: the value is forwarded as
// the producer wrote it.
const (
	headerPayloadHash = "ph"
	headerSubject     = "sj"
)

// RawMessage is the raw-log record of an event: key (project, identity),
// headers (content hash, customer) and the event in the given record format
// (RecordFormatJSON when empty).
func RawMessage(e *domain.Event, format string) (kafka.Message, error) {
	v, err := EncodeRecord(e, format)
	if err != nil {
		return kafka.Message{}, fmt.Errorf("encode event %q: %w", e.ID, err)
	}
	return kafka.Message{
		Key:   RawKey(e.ProjectID, e.Source, e.ID),
		Value: v,
		Headers: []kafka.Header{
			{Key: headerPayloadHash, Value: []byte(e.PayloadHash)},
			{Key: headerSubject, Value: []byte(e.Subject)},
		},
	}, nil
}

// splitRawKey returns the project and the 16-byte identity of a raw key.
func splitRawKey(k []byte) (project string, ident []byte, ok bool) {
	i := bytes.IndexByte(k, 0)
	if i < 0 || len(k)-i-1 != 16 {
		return "", nil, false
	}
	return string(k[:i]), k[i+1:], true
}

func header(m *kafka.Message, name string) string {
	for i := range m.Headers {
		if m.Headers[i].Key == name {
			return string(m.Headers[i].Value)
		}
	}
	return ""
}
