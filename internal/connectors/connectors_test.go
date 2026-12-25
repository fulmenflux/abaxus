package connectors

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func rec(t *testing.T, s string) map[string]any {
	t.Helper()
	var m map[string]any
	d := json.NewDecoder(stringsReader(s))
	d.UseNumber()
	require.NoError(t, d.Decode(&m))
	return m
}

func TestMappingToEvent(t *testing.T) {
	m := Mapping{ID: "req.id", Subject: "acct.id", TypeName: "api_calls", Value: "bytes", Time: "ts",
		Properties: []string{"region", "acct.plan"}}
	ev, err := m.ToEvent(rec(t, `{"req":{"id":"r-1"},"acct":{"id":"cust_9","plan":"pro"},"bytes":"2048","ts":1763942400,"region":"eu"}`))
	require.NoError(t, err)
	assert.Equal(t, "r-1", ev.ID)
	assert.Equal(t, "cust_9", ev.Subject)
	assert.Equal(t, "api_calls", ev.Type)
	assert.Equal(t, "2048", ev.Data.Value.String())
	assert.Equal(t, "2025-11-24T00:00:00Z", ev.Time)
	assert.JSONEq(t, `{"region":"eu","acct.plan":"pro"}`, string(ev.Data.Properties))
}

func TestSubscriptionIsMappedFromRecordsAndOTLP(t *testing.T) {
	m := Mapping{ID: "id", Subject: "c", TypeName: "t", Subscription: "plan.sub"}
	ev, err := m.ToEvent(rec(t, `{"id":"1","c":"cust","plan":{"sub":"sub_9"}}`))
	require.NoError(t, err)
	assert.Equal(t, "sub_9", ev.Data.SubscriptionID)

	res, err := ParseOTLPMetrics([]byte(`{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"m","gauge":{"dataPoints":[
	 {"attributes":[{"key":"customer_id","value":{"stringValue":"c"}},{"key":"subscription_id","value":{"stringValue":"sub_7"}}],"asInt":"1"}]}}]}]}]}`), "")
	require.NoError(t, err)
	require.Len(t, res.Events, 1)
	assert.Equal(t, "sub_7", res.Events[0].Data.SubscriptionID)
	assert.NotContains(t, string(res.Events[0].Data.Properties), "subscription_id")
}

func TestMappingErrorsNameTheField(t *testing.T) {
	m := Mapping{ID: "id", Subject: "who", Type: "what", Value: "n"}
	for name, tc := range map[string]struct{ rec, want string }{
		"no customer": {`{"id":"1","what":"m","n":1}`, `"who"`},
		"no metric":   {`{"id":"1","who":"c","n":1}`, `"what"`},
		"no id":       {`{"who":"c","what":"m","n":1}`, `"id"`},
		"no value":    {`{"id":"1","who":"c","what":"m"}`, `"n"`},
		"bad value":   {`{"id":"1","who":"c","what":"m","n":"lots"}`, `"n"`},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := m.ToEvent(rec(t, tc.rec))
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

func TestMappingDefaultsAndHashID(t *testing.T) {
	m := Mapping{ID: HashID, Subject: "c", TypeName: "logins"}
	a, err := m.ToEvent(rec(t, `{"c":"x","b":1,"a":2}`))
	require.NoError(t, err)
	b, err := m.ToEvent(rec(t, `{"a":2,"b":1,"c":"x"}`))
	require.NoError(t, err)
	assert.Equal(t, a.ID, b.ID, "key order does not change the id")
	assert.Equal(t, "1", a.Data.Value.String(), "no value field means one per record")
}

func TestMappingValidate(t *testing.T) {
	assert.Error(t, Mapping{Subject: "c", TypeName: "t"}.Validate(), "id required")
	assert.Error(t, Mapping{ID: "i", TypeName: "t"}.Validate(), "subject required")
	assert.Error(t, Mapping{ID: "i", Subject: "c"}.Validate(), "metric required")
	assert.NoError(t, Mapping{ID: "i", Subject: "c", TypeName: "t"}.Validate())
}

const otlpBody = `{
 "resourceMetrics":[{
  "resource":{"attributes":[{"key":"service.instance.id","value":{"stringValue":"pod-1"}}]},
  "scopeMetrics":[{"metrics":[
   {"name":"llm.tokens","sum":{"aggregationTemporality":1,"dataPoints":[
     {"attributes":[{"key":"customer_id","value":{"stringValue":"cust_1"}},{"key":"model","value":{"stringValue":"large"}}],
      "timeUnixNano":"1763942400000000000","asInt":"1500"}]}},
   {"name":"queue.depth","gauge":{"dataPoints":[
     {"attributes":[{"key":"customer_id","value":{"stringValue":"cust_1"}}],"timeUnixNano":"1763942400000000000","asDouble":4.5}]}},
   {"name":"cpu.total","sum":{"aggregationTemporality":2,"dataPoints":[
     {"attributes":[{"key":"customer_id","value":{"stringValue":"cust_1"}}],"timeUnixNano":"1763942400000000000","asInt":"9"}]}},
   {"name":"latency","histogram":{}},
   {"name":"no.customer","gauge":{"dataPoints":[{"timeUnixNano":"1","asInt":"1"}]}}
  ]}]}]}`

func TestParseOTLPMetrics(t *testing.T) {
	res, err := ParseOTLPMetrics([]byte(otlpBody), "")
	require.NoError(t, err)

	require.Len(t, res.Events, 2)
	tokens := res.Events[0]
	assert.Equal(t, "llm.tokens", tokens.Type)
	assert.Equal(t, "cust_1", tokens.Subject)
	assert.Equal(t, "1500", tokens.Data.Value.String())
	assert.JSONEq(t, `{"model":"large"}`, string(tokens.Data.Properties), "customer attribute is not a property")
	assert.Equal(t, "otlp", tokens.Source)
	assert.Equal(t, "4.5", res.Events[1].Data.Value.String())

	require.Len(t, res.Skipped, 3)
	joined := ""
	for _, s := range res.Skipped {
		joined += s + "\n"
	}
	assert.Contains(t, joined, "cumulative", "a running total would be counted again on every export")
	assert.Contains(t, joined, "histograms")
	assert.Contains(t, joined, "customer_id")
}

func TestOTLPIDsAreStableAndDistinguishInstances(t *testing.T) {
	a, _ := ParseOTLPMetrics([]byte(otlpBody), "")
	b, _ := ParseOTLPMetrics([]byte(otlpBody), "")
	assert.Equal(t, a.Events[0].ID, b.Events[0].ID, "a retried export sends the same ids")

	other := []byte(`{"resourceMetrics":[{"resource":{"attributes":[{"key":"service.instance.id","value":{"stringValue":"pod-2"}}]},
	 "scopeMetrics":[{"metrics":[{"name":"llm.tokens","sum":{"aggregationTemporality":1,"dataPoints":[
	 {"attributes":[{"key":"customer_id","value":{"stringValue":"cust_1"}},{"key":"model","value":{"stringValue":"large"}}],
	  "timeUnixNano":"1763942400000000000","asInt":"1500"}]}}]}]}]}`)
	c, err := ParseOTLPMetrics(other, "")
	require.NoError(t, err)
	assert.NotEqual(t, a.Events[0].ID, c.Events[0].ID, "two pods at the same instant are two events")
}

func TestParseOTLPRejectsNonOTLP(t *testing.T) {
	_, err := ParseOTLPMetrics([]byte("not json"), "")
	assert.Error(t, err)
}

func stringsReader(s string) *strings.Reader { return strings.NewReader(s) }

func TestLookupPaths(t *testing.T) {
	rec := map[string]any{"a": map[string]any{"b": map[string]any{"c": "deep"}, "": "empty key"}, "x": "top", "n": 3.0}
	for path, want := range map[string]any{"x": "top", "a.b.c": "deep", "a.": "empty key", "n": 3.0} {
		got, ok := lookup(rec, path)
		require.True(t, ok, path)
		require.Equal(t, want, got, path)
	}
	for _, path := range []string{"", "missing", "x.y", "a.b.c.d", "a..c", ".x"} {
		_, ok := lookup(rec, path)
		require.False(t, ok, path)
	}
	allocs := testing.AllocsPerRun(100, func() { _, _ = lookup(rec, "a.b.c") })
	require.Zero(t, allocs)
}
