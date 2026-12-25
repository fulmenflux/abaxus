// Package connectors turns records from other systems into CloudEvents-style
// usage events. A Mapping says which field of a record is the event id, the
// customer, the metric and the value. The REST handlers for OTLP, JSON lines
// and the SQL poller all use it, so a record means the same thing wherever it
// comes from.
package connectors

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
)

// Mapping names the fields of a source record. Each is a dotted path into the
// record ("user.id"). Type may instead be a constant.
type Mapping struct {
	// ID is the field holding a stable record id. It is the idempotency key:
	// a record read twice must give the same id. Use "hash" only when records
	// have no id: then identical records count once.
	ID       string `json:"id"`
	Subject  string `json:"subject"`
	Type     string `json:"type"`                // field holding the metric key
	TypeName string `json:"type_name,omitempty"` // or a constant metric key
	Value    string `json:"value,omitempty"`     // empty means 1 per record
	Time     string `json:"time,omitempty"`
	Source   string `json:"source,omitempty"`
	// Subscription is the field holding the subscription id. Usage is billed
	// to the subscription named on the event, so set it unless the events
	// are not tied to a subscription.
	Subscription string `json:"subscription,omitempty"`
	// Properties lists fields kept as event properties.
	Properties []string `json:"properties,omitempty"`
}

// HashID is the Mapping.ID value that derives the id from the whole record.
const HashID = "hash"

// Validate reports what is missing from the mapping.
func (m Mapping) Validate() error {
	switch {
	case m.ID == "":
		return fmt.Errorf("mapping.id is required (a field with a stable id, or %q to hash the whole record)", HashID)
	case m.Subject == "":
		return fmt.Errorf("mapping.subject is required (the field holding the customer id)")
	case m.Type == "" && m.TypeName == "":
		return fmt.Errorf("mapping.type or mapping.type_name is required (the metric key)")
	}
	return nil
}

// lookup finds a dotted path in a decoded JSON object. It walks the path
// with strings.Cut, so it allocates nothing: it runs for every mapped field
// of every record.
func lookup(rec map[string]any, path string) (any, bool) {
	var cur any = rec
	for rest, more := path, true; more; {
		var part string
		part, rest, more = strings.Cut(rest, ".")
		obj, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		if cur, ok = obj[part]; !ok {
			return nil, false
		}
	}
	return cur, true
}

func asString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case json.Number:
		return t.String()
	case float64:
		return decimal.NewFromFloat(t).String()
	case bool:
		return fmt.Sprint(t)
	case nil:
		return ""
	}
	b, _ := json.Marshal(v)
	return string(b)
}

// ToEvent maps one record. The error says which field is wrong, for the
// per-record result the caller reports.
func (m Mapping) ToEvent(rec map[string]any) (domain.EventInput, error) {
	var ev domain.EventInput

	subject, _ := lookup(rec, m.Subject)
	if ev.Subject = asString(subject); ev.Subject == "" {
		return ev, fmt.Errorf("field %q (customer) is missing or empty", m.Subject)
	}
	if m.TypeName != "" {
		ev.Type = m.TypeName
	} else {
		t, _ := lookup(rec, m.Type)
		if ev.Type = asString(t); ev.Type == "" {
			return ev, fmt.Errorf("field %q (metric) is missing or empty", m.Type)
		}
	}

	value := decimal.NewFromInt(1)
	if m.Value != "" {
		raw, ok := lookup(rec, m.Value)
		if !ok {
			return ev, fmt.Errorf("field %q (value) is missing", m.Value)
		}
		var err error
		if value, err = decimal.NewFromString(asString(raw)); err != nil {
			return ev, fmt.Errorf("field %q (value) is not a number: %q", m.Value, asString(raw))
		}
	}

	if m.Time != "" {
		if raw, ok := lookup(rec, m.Time); ok {
			t, err := ParseTime(raw)
			if err != nil {
				return ev, fmt.Errorf("field %q (time): %w", m.Time, err)
			}
			ev.Time = t.UTC().Format(time.RFC3339Nano)
		}
	}
	if m.Source != "" {
		if raw, ok := lookup(rec, m.Source); ok {
			ev.Source = asString(raw)
		}
	}

	if m.Subscription != "" {
		if raw, ok := lookup(rec, m.Subscription); ok {
			ev.Data.SubscriptionID = asString(raw)
		}
	}

	if m.ID == HashID {
		ev.ID = HashOf(rec)
	} else {
		raw, _ := lookup(rec, m.ID)
		if ev.ID = asString(raw); ev.ID == "" {
			return ev, fmt.Errorf("field %q (id) is missing or empty", m.ID)
		}
	}

	ev.Data.Value = value
	if len(m.Properties) > 0 {
		props := map[string]any{}
		for _, p := range m.Properties {
			if raw, ok := lookup(rec, p); ok {
				props[p] = raw
			}
		}
		if len(props) > 0 {
			b, _ := json.Marshal(props)
			ev.Data.Properties = b
		}
	}
	return ev, nil
}

// HashOf is a stable id for a record: key order does not matter.
func HashOf(rec map[string]any) string {
	b, _ := json.Marshal(rec) // map keys are sorted
	sum := sha256.Sum256(b)
	return "h_" + hex.EncodeToString(sum[:16])
}

// ParseTime accepts RFC 3339 text, Unix seconds or milliseconds, or Unix nanoseconds.
func ParseTime(v any) (time.Time, error) {
	s := asString(v)
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t, nil
	}
	n, err := decimal.NewFromString(s)
	if err != nil {
		return time.Time{}, fmt.Errorf("not a timestamp: %q", s)
	}
	i := n.IntPart()
	switch {
	case i > 1e17:
		return time.Unix(0, i), nil
	case i > 1e11:
		return time.UnixMilli(i), nil
	}
	return time.Unix(i, 0), nil
}
