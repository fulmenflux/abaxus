package manifest

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeStore keeps metrics and plans in memory.
type fakeStore struct {
	metrics map[string]domain.Metric
	plans   map[string]domain.PricePlan // latest version per id
}

func newFake() *fakeStore {
	return &fakeStore{metrics: map[string]domain.Metric{}, plans: map[string]domain.PricePlan{}}
}

func (f *fakeStore) ListMetrics(context.Context) ([]domain.Metric, error) {
	var out []domain.Metric
	for _, m := range f.metrics {
		out = append(out, m)
	}
	return out, nil
}
func (f *fakeStore) InsertMetric(_ context.Context, m domain.Metric) error {
	f.metrics[m.Key] = m
	return nil
}
func (f *fakeStore) UpdateMetric(_ context.Context, key, name string, props []string, skew *int, pol *string) error {
	m := f.metrics[key]
	m.DisplayName, m.FilterableProps = name, props
	m.ClockSkewToleranceSeconds, m.LateEventPolicy = *skew, *pol
	f.metrics[key] = m
	return nil
}
func (f *fakeStore) LatestPlans(context.Context) ([]domain.PricePlan, error) {
	var out []domain.PricePlan
	for _, p := range f.plans {
		out = append(out, p)
	}
	return out, nil
}
func (f *fakeStore) InsertPlan(_ context.Context, p domain.PricePlan, _ []byte) error {
	f.plans[p.ID] = p
	return nil
}

const base = `
apiVersion: abaxus/v1
metrics:
  - key: api_calls
    display_name: API calls
    aggregation_type: sum
plans:
  - id: pro
    name: Pro
    charges:
      - key: calls
        metric_key: api_calls
        model: per_unit
        properties: { unit_amount: "0.002" }
    entitlements:
      - { feature_key: sso, type: boolean, value: true }
`

func run(t *testing.T, st *fakeStore, doc string, dry bool) Report {
	t.Helper()
	m, err := Parse([]byte(doc))
	require.NoError(t, err)
	rep, steps, err := Plan(context.Background(), st, m)
	require.NoError(t, err)
	rep.DryRun = dry
	if !dry {
		rep, err = Apply(context.Background(), rep, steps)
		require.NoError(t, err)
	}
	return rep
}

func actions(r Report) map[string]Action {
	out := map[string]Action{}
	for _, x := range r.Results {
		out[x.Kind+"/"+x.Key] = x.Action
	}
	return out
}

func TestApplyCreatesThenIsIdempotent(t *testing.T) {
	st := newFake()

	dry := run(t, st, base, true)
	assert.False(t, dry.Applied)
	assert.Empty(t, st.metrics, "dry run changes nothing")
	assert.Equal(t, ActionCreate, actions(dry)["metric/api_calls"])

	first := run(t, st, base, false)
	assert.True(t, first.Applied)
	assert.Equal(t, map[string]Action{"metric/api_calls": ActionCreate, "plan/pro": ActionCreate}, actions(first))
	assert.Equal(t, "1", st.plans["pro"].Version)

	second := run(t, st, base, false)
	assert.Equal(t, map[string]Action{"metric/api_calls": ActionUnchanged, "plan/pro": ActionUnchanged}, actions(second),
		"applying twice changes nothing")
}

func TestApplyUpdatesMetricAndVersionsPlan(t *testing.T) {
	st := newFake()
	run(t, st, base, false)

	changed := `
apiVersion: abaxus/v1
metrics:
  - { key: api_calls, display_name: "API requests", aggregation_type: sum, late_event_policy: quarantine }
plans:
  - id: pro
    name: Pro
    charges:
      - { key: calls, metric_key: api_calls, model: per_unit, properties: { unit_amount: "0.003" } }
    entitlements:
      - { feature_key: sso, type: boolean, value: true }
`
	rep := run(t, st, changed, false)
	assert.Equal(t, ActionUpdate, actions(rep)["metric/api_calls"])
	assert.Equal(t, ActionCreate, actions(rep)["plan/pro"])
	assert.Equal(t, "2", st.plans["pro"].Version, "changed content publishes the next version")
	assert.Equal(t, "API requests", st.metrics["api_calls"].DisplayName)
	assert.Equal(t, "quarantine", st.metrics["api_calls"].LateEventPolicy)
}

func TestConflictsAndInvalidBlockEverything(t *testing.T) {
	cases := map[string]struct {
		doc  string
		want Action
		key  string
	}{
		"aggregation change is a conflict": {
			doc:  "apiVersion: abaxus/v1\nmetrics:\n  - { key: api_calls, display_name: x, aggregation_type: max }\n",
			want: ActionConflict, key: "metric/api_calls",
		},
		"same version, different content": {
			doc:  "apiVersion: abaxus/v1\nplans:\n  - id: pro\n    version: \"1\"\n    charges:\n      - { key: calls, metric_key: api_calls, model: per_unit, properties: { unit_amount: \"9\" } }\n",
			want: ActionConflict, key: "plan/pro",
		},
		"unknown metric in a charge": {
			doc:  "apiVersion: abaxus/v1\nplans:\n  - id: new\n    charges:\n      - { key: c, metric_key: nope, model: per_unit }\n",
			want: ActionInvalid, key: "plan/new",
		},
		"bad aggregation type": {
			doc:  "apiVersion: abaxus/v1\nmetrics:\n  - { key: m2, display_name: x, aggregation_type: median }\n",
			want: ActionInvalid, key: "metric/m2",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			st := newFake()
			run(t, st, base, false)
			// A valid new metric rides along: it must not be applied.
			doc := tc.doc + "  # extra\n"
			m, err := Parse([]byte(doc))
			require.NoError(t, err)
			m.Metrics = append(m.Metrics, MetricSpec{Key: "rides_along", DisplayName: "x", AggregationType: "sum"})
			rep, steps, err := Plan(context.Background(), st, m)
			require.NoError(t, err)
			assert.False(t, rep.OK())
			assert.Equal(t, tc.want, actions(rep)[tc.key])
			rep, err = Apply(context.Background(), rep, steps)
			require.NoError(t, err)
			assert.False(t, rep.Applied)
			_, created := st.metrics["rides_along"]
			assert.False(t, created, "nothing is applied when any resource is wrong")
		})
	}
}

func TestParseRejectsBadDocuments(t *testing.T) {
	for name, doc := range map[string]string{
		"wrong version":  "apiVersion: abaxus/v2\n",
		"unknown field":  "apiVersion: abaxus/v1\nmetrcs: []\n",
		"not a document": ": : :",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse([]byte(doc))
			assert.Error(t, err)
		})
	}
}

func TestParseAcceptsJSON(t *testing.T) {
	m, err := Parse([]byte(`{"apiVersion":"abaxus/v1","metrics":[{"key":"a","display_name":"A","aggregation_type":"sum"}]}`))
	require.NoError(t, err)
	assert.Len(t, m.Metrics, 1)
}

func TestExportRoundTrips(t *testing.T) {
	st := newFake()
	run(t, st, base, false)
	m, err := Export(context.Background(), st)
	require.NoError(t, err)
	out, err := YAML(m)
	require.NoError(t, err)

	fresh := newFake()
	rep := run(t, fresh, string(out), false)
	assert.True(t, rep.Applied)
	again := run(t, fresh, string(out), false)
	for k, a := range actions(again) {
		assert.Equal(t, ActionUnchanged, a, k)
	}
	b1, _ := json.Marshal(st.plans["pro"].Charges)
	b2, _ := json.Marshal(fresh.plans["pro"].Charges)
	assert.JSONEq(t, string(b1), string(b2))
}
