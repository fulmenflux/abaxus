package metrics

import (
	"github.com/abaxus/abaxus-api/internal/aggregation"
	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/validation"
)

// Normalize applies defaults to m and validates it. It is the single rule set
// for creating a metric, used by the REST handler and the manifest applier.
func Normalize(m *domain.Metric) *validation.FieldError {
	if m.Key == "" {
		return validation.Errorf("key", "key is required")
	}
	if !aggregation.Type(m.AggregationType).IsValid() {
		return validation.Errorf("aggregation_type",
			"aggregation_type must be one of: sum, count, max, min, last, unique_count, percentile")
	}
	if m.ValueType == "" {
		m.ValueType = "decimal"
	}
	if m.LateEventPolicy == "" {
		m.LateEventPolicy = config.DefaultLateEventPolicy
	} else if !config.IsValidLateEventPolicy(m.LateEventPolicy) {
		return validation.Errorf("late_event_policy",
			"late_event_policy must be one of: accept_into_open_period, route_to_next_period, reject, quarantine")
	}
	if m.ClockSkewToleranceSeconds == 0 {
		m.ClockSkewToleranceSeconds = config.DefaultClockSkewToleranceSeconds
	} else if m.ClockSkewToleranceSeconds < 0 {
		return validation.Errorf("clock_skew_tolerance_seconds", "clock_skew_tolerance_seconds must be >= 0")
	}
	if m.Kind == "" {
		m.Kind = config.DefaultMetricKind
	} else if !config.IsValidMetricKind(m.Kind) {
		return validation.Errorf("kind", "kind must be one of: counter, outcome")
	}
	if m.Kind == config.MetricKindOutcome &&
		m.AggregationType != string(aggregation.Count) && m.AggregationType != string(aggregation.UniqueCount) {
		return validation.Errorf("aggregation_type", "outcome metrics must use aggregation_type count or unique_count")
	}
	m.Active = true
	return nil
}
