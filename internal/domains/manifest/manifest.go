// Package manifest applies and exports a project's configuration as one
// document: metrics and price plans. The same document works as a template,
// can be reviewed before it is applied (dry run), and applying it twice
// changes nothing the second time.
package manifest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/metrics"
	"github.com/abaxus/abaxus-api/internal/domains/priceplans"
	"gopkg.in/yaml.v3"
)

// APIVersion is the only manifest version this server accepts.
const APIVersion = "abaxus/v1"

// Manifest is the document format.
type Manifest struct {
	APIVersion string       `json:"apiVersion"`
	Metrics    []MetricSpec `json:"metrics,omitempty"`
	Plans      []PlanSpec   `json:"plans,omitempty"`
}

// MetricSpec is a metric as written in a manifest.
type MetricSpec struct {
	Key                       string   `json:"key"`
	DisplayName               string   `json:"display_name"`
	AggregationType           string   `json:"aggregation_type"`
	ValueType                 string   `json:"value_type,omitempty"`
	Kind                      string   `json:"kind,omitempty"`
	FilterableProperties      []string `json:"filterable_properties,omitempty"`
	LateEventPolicy           string   `json:"late_event_policy,omitempty"`
	ClockSkewToleranceSeconds int      `json:"clock_skew_tolerance_seconds,omitempty"`
}

func (s MetricSpec) metric() domain.Metric {
	return domain.Metric{
		Key: s.Key, DisplayName: s.DisplayName, AggregationType: s.AggregationType, ValueType: s.ValueType,
		Kind: s.Kind, FilterableProps: s.FilterableProperties, LateEventPolicy: s.LateEventPolicy,
		ClockSkewToleranceSeconds: s.ClockSkewToleranceSeconds,
	}
}

// PlanSpec is a price plan version as written in a manifest. Leave version
// out to publish the next version when the content changed.
type PlanSpec struct {
	ID           string                    `json:"id"`
	Name         string                    `json:"name,omitempty"`
	Version      string                    `json:"version,omitempty"`
	Currency     string                    `json:"currency,omitempty"`
	Changelog    string                    `json:"changelog,omitempty"`
	Charges      []domain.Charge           `json:"charges"`
	Entitlements []domain.EntitlementInput `json:"entitlements,omitempty"`
}

func (s PlanSpec) plan() domain.PricePlan {
	return domain.PricePlan{
		ID: s.ID, Name: s.Name, Version: s.Version, Currency: s.Currency, Changelog: s.Changelog,
		Charges: s.Charges, Entitlements: s.Entitlements,
	}
}

// Action is what applying one resource does.
type Action string

const (
	ActionCreate    Action = "create"
	ActionUpdate    Action = "update"
	ActionUnchanged Action = "unchanged"
	ActionConflict  Action = "conflict"
	ActionInvalid   Action = "invalid"
)

// Result is the outcome for one resource.
type Result struct {
	Kind   string `json:"kind"`
	Key    string `json:"key"`
	Action Action `json:"action"`
	Detail string `json:"detail,omitempty"`
	// Version is the plan version that is or would be published.
	Version string `json:"version,omitempty"`
}

// Report is the answer to an apply request.
type Report struct {
	DryRun  bool     `json:"dry_run"`
	Applied bool     `json:"applied"`
	Results []Result `json:"results"`
}

// OK is true when nothing is invalid or in conflict.
func (r Report) OK() bool {
	for _, x := range r.Results {
		if x.Action == ActionConflict || x.Action == ActionInvalid {
			return false
		}
	}
	return true
}

// Parse reads a YAML or JSON manifest. YAML is converted to JSON first so the
// domain types' json tags are the only schema.
func Parse(body []byte) (Manifest, error) {
	var generic any
	if err := yaml.Unmarshal(body, &generic); err != nil {
		return Manifest{}, fmt.Errorf("not valid YAML or JSON: %w", err)
	}
	js, err := json.Marshal(normalize(generic))
	if err != nil {
		return Manifest{}, err
	}
	var m Manifest
	dec := json.NewDecoder(bytes.NewReader(js))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return Manifest{}, fmt.Errorf("manifest: %w", err)
	}
	if m.APIVersion != APIVersion {
		return Manifest{}, fmt.Errorf("apiVersion must be %q", APIVersion)
	}
	return m, nil
}

// normalize turns yaml's map[any]any into JSON-encodable maps.
func normalize(v any) any {
	switch t := v.(type) {
	case map[string]any:
		for k, x := range t {
			t[k] = normalize(x)
		}
		return t
	case map[any]any:
		out := make(map[string]any, len(t))
		for k, x := range t {
			out[fmt.Sprint(k)] = normalize(x)
		}
		return out
	case []any:
		for i, x := range t {
			t[i] = normalize(x)
		}
		return t
	}
	return v
}

// Store is the persistence the applier needs. The metric and plan
// repositories satisfy it, so applying a manifest uses the same code paths
// and validation as the REST endpoints.
type Store interface {
	ListMetrics(ctx context.Context) ([]domain.Metric, error)
	InsertMetric(ctx context.Context, m domain.Metric) error
	UpdateMetric(ctx context.Context, key string, displayName string, props []string, skew *int, policy *string) error
	LatestPlans(ctx context.Context) ([]domain.PricePlan, error)
	InsertPlan(ctx context.Context, p domain.PricePlan, raw []byte) error
}

// Plan works out what applying m would do, without changing anything.
// Invalid or conflicting resources are reported, not applied.
func Plan(ctx context.Context, st Store, m Manifest) (Report, []step, error) {
	var rep Report
	var steps []step

	existing, err := st.ListMetrics(ctx)
	if err != nil {
		return rep, nil, err
	}
	byKey := map[string]domain.Metric{}
	for _, e := range existing {
		byKey[e.Key] = e
	}
	seen := map[string]bool{}
	for _, spec := range m.Metrics {
		m := spec.metric()
		res := Result{Kind: "metric", Key: m.Key}
		if fe := metrics.Normalize(&m); fe != nil {
			res.Action, res.Detail = ActionInvalid, fe.Error()
			rep.Results = append(rep.Results, res)
			continue
		}
		if seen[m.Key] {
			res.Action, res.Detail = ActionInvalid, "listed twice"
			rep.Results = append(rep.Results, res)
			continue
		}
		seen[m.Key] = true
		have, ok := byKey[m.Key]
		switch {
		case !ok:
			res.Action = ActionCreate
			steps = append(steps, step{run: func(ctx context.Context) error { return st.InsertMetric(ctx, m) }})
		case have.AggregationType != m.AggregationType || have.ValueType != m.ValueType || have.Kind != m.Kind:
			res.Action = ActionConflict
			res.Detail = "aggregation_type, value_type and kind cannot change after creation"
		case have.DisplayName == m.DisplayName && have.ClockSkewToleranceSeconds == m.ClockSkewToleranceSeconds &&
			have.LateEventPolicy == m.LateEventPolicy && canon(have.FilterableProps) == canon(m.FilterableProps):
			res.Action = ActionUnchanged
		default:
			res.Action = ActionUpdate
			skew, pol := m.ClockSkewToleranceSeconds, m.LateEventPolicy
			steps = append(steps, step{run: func(ctx context.Context) error {
				return st.UpdateMetric(ctx, m.Key, m.DisplayName, m.FilterableProps, &skew, &pol)
			}})
		}
		rep.Results = append(rep.Results, res)
	}

	latest, err := st.LatestPlans(ctx)
	if err != nil {
		return rep, nil, err
	}
	planByID := map[string]domain.PricePlan{}
	for _, p := range latest {
		planByID[p.ID] = p
	}
	// A plan may only charge for a metric that exists or is created here.
	known := map[string]bool{}
	for k := range byKey {
		known[k] = true
	}
	for k := range seen {
		known[k] = true
	}
	seenPlan := map[string]bool{}
	for _, spec := range m.Plans {
		p := spec.plan()
		res := Result{Kind: "plan", Key: p.ID}
		explicitVersion := p.Version != ""
		if fe := priceplans.Normalize(&p); fe != nil {
			res.Action, res.Detail = ActionInvalid, fe.Error()
			rep.Results = append(rep.Results, res)
			continue
		}
		if seenPlan[p.ID] {
			res.Action, res.Detail = ActionInvalid, "listed twice"
			rep.Results = append(rep.Results, res)
			continue
		}
		seenPlan[p.ID] = true
		if missing := firstUnknownMetric(p, known); missing != "" {
			res.Action, res.Detail = ActionInvalid, fmt.Sprintf("charge uses metric %q, which does not exist", missing)
			rep.Results = append(rep.Results, res)
			continue
		}
		have, ok := planByID[p.ID]
		switch {
		case !ok:
			res.Action, res.Version = ActionCreate, p.Version
		case planContent(have) == planContent(p):
			res.Action, res.Version = ActionUnchanged, have.Version
			rep.Results = append(rep.Results, res)
			continue
		case explicitVersion && p.Version == have.Version:
			res.Action = ActionConflict
			res.Detail = fmt.Sprintf("version %s is published with different content; plan versions are immutable, raise the version", have.Version)
			rep.Results = append(rep.Results, res)
			continue
		case explicitVersion:
			res.Action, res.Version = ActionCreate, p.Version
		default:
			n, err := strconv.Atoi(have.Version)
			if err != nil {
				res.Action = ActionConflict
				res.Detail = fmt.Sprintf("latest version %q is not a number; set version explicitly", have.Version)
				rep.Results = append(rep.Results, res)
				continue
			}
			p.Version = strconv.Itoa(n + 1)
			res.Action, res.Version = ActionCreate, p.Version
			res.Detail = fmt.Sprintf("content changed: publishes version %s", p.Version)
		}
		rep.Results = append(rep.Results, res)
		plan := p
		steps = append(steps, step{run: func(ctx context.Context) error {
			raw, err := json.Marshal(plan)
			if err != nil {
				return err
			}
			return st.InsertPlan(ctx, plan, raw)
		}})
	}
	return rep, steps, nil
}

type step struct {
	run func(context.Context) error
}

// Apply runs the steps of a clean plan. Nothing runs if any resource is
// invalid or in conflict. Steps are separate statements, not one transaction:
// a failure part-way leaves the earlier resources applied, and applying again
// continues from there because finished resources then report unchanged.
func Apply(ctx context.Context, rep Report, steps []step) (Report, error) {
	if !rep.OK() {
		return rep, nil
	}
	for _, s := range steps {
		if err := s.run(ctx); err != nil {
			return rep, err
		}
	}
	rep.Applied = true
	return rep, nil
}

func firstUnknownMetric(p domain.PricePlan, known map[string]bool) string {
	for _, c := range p.Charges {
		if !known[c.MetricKey] {
			return c.MetricKey
		}
	}
	return ""
}

// planContent is the part of a plan that makes two versions different.
func planContent(p domain.PricePlan) string {
	return canon(map[string]any{"name": p.Name, "currency": p.Currency, "charges": p.Charges, "entitlements": p.Entitlements})
}

// canon is a stable string for any JSON-encodable value: key order and
// whitespace inside raw JSON do not matter.
func canon(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	var back any
	if json.Unmarshal(b, &back) != nil {
		return string(b)
	}
	out, _ := json.Marshal(back)
	return string(out)
}

// Export builds a manifest from the project's current configuration.
func Export(ctx context.Context, st Store) (Manifest, error) {
	ms, err := st.ListMetrics(ctx)
	if err != nil {
		return Manifest{}, err
	}
	ps, err := st.LatestPlans(ctx)
	if err != nil {
		return Manifest{}, err
	}
	out := Manifest{APIVersion: APIVersion}
	for _, m := range ms {
		if !m.Active {
			continue
		}
		out.Metrics = append(out.Metrics, MetricSpec{
			Key: m.Key, DisplayName: m.DisplayName, AggregationType: m.AggregationType, ValueType: m.ValueType,
			Kind: m.Kind, FilterableProperties: m.FilterableProps, LateEventPolicy: m.LateEventPolicy,
			ClockSkewToleranceSeconds: m.ClockSkewToleranceSeconds,
		})
	}
	for _, p := range ps {
		if p.DeprecatedAt != nil {
			continue
		}
		out.Plans = append(out.Plans, PlanSpec{
			ID: p.ID, Name: p.Name, Version: p.Version, Currency: p.Currency, Changelog: p.Changelog,
			Charges: p.Charges, Entitlements: p.Entitlements,
		})
	}
	return out, nil
}

// YAML renders m as YAML using the JSON field names.
func YAML(m Manifest) ([]byte, error) {
	js, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	var generic any
	if err := json.Unmarshal(js, &generic); err != nil {
		return nil, err
	}
	return yaml.Marshal(generic)
}
