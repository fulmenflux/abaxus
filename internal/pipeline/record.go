package pipeline

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
)

// Record formats of the raw and accepted logs. The dedup stage forwards the
// value unchanged, so both topics carry what the gateway wrote.
//
// A JSON record is the event as encoding/json writes it and always starts
// with '{'. A binary record starts with a one-byte format tag that no JSON
// document can start with, so a reader tells them apart from the first byte
// and reads both: records written before the writer was switched, or by a
// gateway that is not upgraded yet, stay readable (rolling upgrade, replay).
const (
	RecordFormatJSON   = "json"
	RecordFormatBinary = "binary"
)

// recordTagV1 opens a binary record, version 1. JSON never starts with a
// control character, so the tag cannot be mistaken for a JSON record.
const recordTagV1 = 0x01

// Binary record, version 1, after the tag byte:
//
//	9 strings, each uvarint length + bytes: seq, id, source, specversion,
//	  type, subject, project_id, payload_hash, data.subscription_id
//	data.value: uvarint length + the decimal's text (decimal.String, the text
//	  the JSON record carries, so both formats decode to the same value)
//	data.properties: uvarint length + bytes (0 = absent)
//	time, received_at: varint unix seconds, uvarint nanoseconds, varint UTC
//	  offset in seconds
//	aggregation_period_override: one byte 0 (absent) or 1 followed by a time
//
// Fields are only ever appended in a new version with a new tag; a version-1
// reader refuses other tags instead of guessing.

var errRecordTruncated = errors.New("binary record truncated")

// EncodeRecord returns the log value of an event in the given format. An
// empty or unknown format means JSON.
func EncodeRecord(e *domain.Event, format string) ([]byte, error) {
	if format != RecordFormatBinary {
		return json.Marshal(e)
	}
	return AppendBinaryRecord(nil, e), nil
}

// AppendBinaryRecord appends the binary record of e to dst.
func AppendBinaryRecord(dst []byte, e *domain.Event) []byte {
	value := e.Data.Value.String()
	n := 1 + 3*binary.MaxVarintLen64 + 2*timeMaxLen + 11*binary.MaxVarintLen64 +
		len(e.Seq) + len(e.ID) + len(e.Source) + len(e.SpecVersion) + len(e.Type) + len(e.Subject) +
		len(e.ProjectID) + len(e.PayloadHash) + len(e.Data.SubscriptionID) + len(value) + len(e.Data.Properties)
	if cap(dst)-len(dst) < n {
		grown := make([]byte, len(dst), len(dst)+n)
		copy(grown, dst)
		dst = grown
	}
	dst = append(dst, recordTagV1)
	for _, s := range [...]string{e.Seq, e.ID, e.Source, e.SpecVersion, e.Type, e.Subject,
		e.ProjectID, e.PayloadHash, e.Data.SubscriptionID, value} {
		dst = binary.AppendUvarint(dst, uint64(len(s)))
		dst = append(dst, s...)
	}
	dst = binary.AppendUvarint(dst, uint64(len(e.Data.Properties)))
	dst = append(dst, e.Data.Properties...)
	dst = appendTime(dst, e.Time)
	dst = appendTime(dst, e.ReceivedAt)
	if e.AggregationPeriodOverride == nil {
		return append(dst, 0)
	}
	return appendTime(append(dst, 1), *e.AggregationPeriodOverride)
}

const timeMaxLen = 3 * binary.MaxVarintLen64

func appendTime(dst []byte, t time.Time) []byte {
	_, off := t.Zone()
	dst = binary.AppendVarint(dst, t.Unix())
	dst = binary.AppendUvarint(dst, uint64(t.Nanosecond()))
	return binary.AppendVarint(dst, int64(off))
}

// DecodeRecord decodes a log value written in either format into e.
func DecodeRecord(b []byte, e *domain.Event) error {
	if len(b) > 0 && b[0] == recordTagV1 {
		return decodeBinaryRecord(b[1:], e)
	}
	if len(b) > 0 && b[0] < 0x20 && b[0] != '\t' && b[0] != '\n' && b[0] != '\r' {
		return fmt.Errorf("unknown record format tag 0x%02x", b[0])
	}
	return json.Unmarshal(b, e)
}

// IsBinaryRecord reports whether b is a binary record.
func IsBinaryRecord(b []byte) bool { return len(b) > 0 && b[0] == recordTagV1 }

// RecordJSON returns the JSON form of a log value: the value itself when it
// is a JSON record, the event re-encoded as JSON when it is a binary record.
// Anomaly payloads and dead-topic records use it so an operator always reads
// and republishes JSON, whatever format the gateway wrote. ok is false when a
// binary record cannot be decoded; b is then returned unchanged.
func RecordJSON(b []byte) (out []byte, ok bool) {
	if !IsBinaryRecord(b) {
		return b, true
	}
	var e domain.Event
	if err := decodeBinaryRecord(b[1:], &e); err != nil {
		return b, false
	}
	j, err := json.Marshal(&e)
	if err != nil {
		return b, false
	}
	return j, true
}

// decodeBinaryRecord decodes a version-1 body. All string fields share one
// allocation: they are cut from a single string copied from b, so the event
// never aliases the Kafka message buffer. Properties get their own copy for
// the same reason.
func decodeBinaryRecord(b []byte, e *domain.Event) error {
	var lens [10]int
	total := 0
	p := b
	for i := range lens {
		n, k := binary.Uvarint(p)
		if k <= 0 || n > uint64(len(p)-k) {
			return errRecordTruncated
		}
		lens[i] = int(n)
		total += int(n)
		p = p[k+int(n):]
	}
	// Second pass: copy the ten strings into one buffer.
	buf := make([]byte, 0, total)
	p = b
	for i := range lens {
		_, k := binary.Uvarint(p)
		buf = append(buf, p[k:k+lens[i]]...)
		p = p[k+lens[i]:]
	}
	all := string(buf)
	var fields [10]string
	at := 0
	for i, n := range lens {
		fields[i] = all[at : at+n]
		at += n
	}

	n, k := binary.Uvarint(p)
	if k <= 0 || n > uint64(len(p)-k) {
		return errRecordTruncated
	}
	var props json.RawMessage
	if n > 0 {
		props = append(json.RawMessage(nil), p[k:k+int(n)]...)
	}
	p = p[k+int(n):]

	var ev domain.Event
	var err error
	if ev.Time, p, err = readTime(p); err != nil {
		return err
	}
	if ev.ReceivedAt, p, err = readTime(p); err != nil {
		return err
	}
	if len(p) == 0 {
		return errRecordTruncated
	}
	switch p[0] {
	case 0:
		p = p[1:]
	case 1:
		var t time.Time
		if t, p, err = readTime(p[1:]); err != nil {
			return err
		}
		ev.AggregationPeriodOverride = &t
	default:
		return fmt.Errorf("binary record: bad override flag %d", p[0])
	}
	if len(p) != 0 {
		return fmt.Errorf("binary record: %d trailing bytes", len(p))
	}

	ev.Seq, ev.ID, ev.Source, ev.SpecVersion, ev.Type = fields[0], fields[1], fields[2], fields[3], fields[4]
	ev.Subject, ev.ProjectID, ev.PayloadHash = fields[5], fields[6], fields[7]
	ev.Data.SubscriptionID = fields[8]
	if ev.Data.Value, err = decimal.NewFromString(fields[9]); err != nil {
		return fmt.Errorf("binary record: value %q: %w", fields[9], err)
	}
	ev.Data.Properties = props
	*e = ev
	return nil
}

func readTime(p []byte) (time.Time, []byte, error) {
	sec, k := binary.Varint(p)
	if k <= 0 {
		return time.Time{}, nil, errRecordTruncated
	}
	p = p[k:]
	nsec, k := binary.Uvarint(p)
	if k <= 0 || nsec >= 1e9 {
		return time.Time{}, nil, errRecordTruncated
	}
	p = p[k:]
	off, k := binary.Varint(p)
	if k <= 0 {
		return time.Time{}, nil, errRecordTruncated
	}
	t := time.Unix(sec, int64(nsec)).UTC()
	if off != 0 {
		t = t.In(time.FixedZone("", int(off)))
	}
	return t, p[k:], nil
}
