package connectors

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
)

// OTLPCustomerAttribute is the attribute that names the customer on a data
// point (or its resource) when none is configured.
const OTLPCustomerAttribute = "customer_id"

// OTLPSubscriptionAttribute names the subscription the usage is billed to.
const OTLPSubscriptionAttribute = "subscription_id"

// otlp JSON shapes (OTLP/HTTP, ExportMetricsServiceRequest). Only the fields
// that matter for usage are decoded.
type otlpRequest struct {
	ResourceMetrics []struct {
		Resource struct {
			Attributes []otlpKV `json:"attributes"`
		} `json:"resource"`
		ScopeMetrics []struct {
			Metrics []otlpMetric `json:"metrics"`
		} `json:"scopeMetrics"`
	} `json:"resourceMetrics"`
}

type otlpKV struct {
	Key   string `json:"key"`
	Value struct {
		String *string  `json:"stringValue"`
		Int    *string  `json:"intValue"` // 64-bit ints are strings in OTLP JSON
		Double *float64 `json:"doubleValue"`
		Bool   *bool    `json:"boolValue"`
	} `json:"value"`
}

type otlpMetric struct {
	Name string `json:"name"`
	Sum  *struct {
		AggregationTemporality int         `json:"aggregationTemporality"`
		DataPoints             []otlpPoint `json:"dataPoints"`
	} `json:"sum"`
	Gauge *struct {
		DataPoints []otlpPoint `json:"dataPoints"`
	} `json:"gauge"`
	Histogram *json.RawMessage `json:"histogram"`
	Summary   *json.RawMessage `json:"summary"`
}

type otlpPoint struct {
	Attributes   []otlpKV `json:"attributes"`
	TimeUnixNano string   `json:"timeUnixNano"`
	AsInt        *string  `json:"asInt"`
	AsDouble     *float64 `json:"asDouble"`
}

const temporalityDelta = 1

func (kv otlpKV) text() string {
	switch {
	case kv.Value.String != nil:
		return *kv.Value.String
	case kv.Value.Int != nil:
		return *kv.Value.Int
	case kv.Value.Double != nil:
		return strconv.FormatFloat(*kv.Value.Double, 'f', -1, 64)
	case kv.Value.Bool != nil:
		return strconv.FormatBool(*kv.Value.Bool)
	}
	return ""
}

// OTLPResult is the events found in an OTLP export and what was skipped.
type OTLPResult struct {
	Events []domain.EventInput
	// Skipped says why a metric or point was not turned into an event.
	Skipped []string
}

// ParseOTLPMetrics reads an OTLP/HTTP JSON metrics export.
//
// A delta sum or a gauge becomes one event per data point. A cumulative sum is
// refused: counting its running total as usage would count the same usage again
// on every export. Histograms and summaries are skipped.
//
// The event id is derived from the metric, the point's attributes and its
// timestamp, so a collector that retries an export sends the same ids.
func ParseOTLPMetrics(body []byte, customerAttribute string) (OTLPResult, error) {
	if customerAttribute == "" {
		customerAttribute = OTLPCustomerAttribute
	}
	var req otlpRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return OTLPResult{}, fmt.Errorf("not an OTLP JSON metrics export: %w", err)
	}
	var res OTLPResult
	for _, rm := range req.ResourceMetrics {
		resAttrs := attrMap(rm.Resource.Attributes)
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				var points []otlpPoint
				switch {
				case m.Sum != nil && m.Sum.AggregationTemporality != temporalityDelta:
					res.Skipped = append(res.Skipped, fmt.Sprintf(
						"%s: cumulative sum. Set the exporter's temporality to delta, or counted usage would repeat on every export", m.Name))
					continue
				case m.Sum != nil:
					points = m.Sum.DataPoints
				case m.Gauge != nil:
					points = m.Gauge.DataPoints
				default:
					res.Skipped = append(res.Skipped, m.Name+": histograms and summaries are not supported")
					continue
				}
				for i, p := range points {
					ev, err := otlpEvent(m.Name, p, resAttrs, customerAttribute)
					if err != nil {
						res.Skipped = append(res.Skipped, fmt.Sprintf("%s point %d: %v", m.Name, i, err))
						continue
					}
					res.Events = append(res.Events, ev)
				}
			}
		}
	}
	return res, nil
}

func attrMap(kvs []otlpKV) map[string]string {
	out := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		out[kv.Key] = kv.text()
	}
	return out
}

func otlpEvent(name string, p otlpPoint, resource map[string]string, customerAttr string) (domain.EventInput, error) {
	attrs := attrMap(p.Attributes)
	subject := attrs[customerAttr]
	if subject == "" {
		subject = resource[customerAttr]
	}
	if subject == "" {
		return domain.EventInput{}, fmt.Errorf("no %q attribute on the point or its resource", customerAttr)
	}

	var value decimal.Decimal
	switch {
	case p.AsInt != nil:
		v, err := decimal.NewFromString(*p.AsInt)
		if err != nil {
			return domain.EventInput{}, fmt.Errorf("asInt is not a number")
		}
		value = v
	case p.AsDouble != nil:
		value = decimal.NewFromFloat(*p.AsDouble)
	default:
		return domain.EventInput{}, fmt.Errorf("point has no value")
	}

	ev := domain.EventInput{Type: name, Subject: subject, Source: "otlp"}
	ev.Data.Value = value
	if p.TimeUnixNano != "" {
		ns, err := strconv.ParseInt(p.TimeUnixNano, 10, 64)
		if err != nil {
			return domain.EventInput{}, fmt.Errorf("timeUnixNano is not a number")
		}
		ev.Time = time.Unix(0, ns).UTC().Format(time.RFC3339Nano)
	}

	if sid := attrs[OTLPSubscriptionAttribute]; sid != "" {
		ev.Data.SubscriptionID = sid
	} else if sid := resource[OTLPSubscriptionAttribute]; sid != "" {
		ev.Data.SubscriptionID = sid
	}

	props := map[string]string{}
	for k, v := range attrs {
		if k != customerAttr && k != OTLPSubscriptionAttribute {
			props[k] = v
		}
	}
	if len(props) > 0 {
		b, _ := json.Marshal(props)
		ev.Data.Properties = b
	}
	ev.ID = otlpID(name, subject, p.TimeUnixNano, attrs, resource)
	return ev, nil
}

// otlpID derives the event id. The resource's attributes are part of it, so two
// instances reporting the same metric at the same instant stay two events.
func otlpID(name, subject, timeNano string, attrs, resource map[string]string) string {
	var b strings.Builder
	b.WriteString(name + "\x00" + subject + "\x00" + timeNano)
	for _, group := range []struct {
		prefix string
		m      map[string]string
	}{{"a:", attrs}, {"r:", resource}} {
		keys := make([]string, 0, len(group.m))
		for k := range group.m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			b.WriteString("\x00" + group.prefix + k + "=" + group.m[k])
		}
	}
	sum := sha256.Sum256([]byte(b.String()))
	return "otlp_" + hex.EncodeToString(sum[:16])
}
