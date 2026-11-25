package test

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConnectorsOverHTTP(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	cust := st.nextID("conn")

	sum := func(metric string) string {
		var v string
		_ = st.db.QueryRow(context.Background(),
			`SELECT COALESCE(sum(agg_value),0)::numeric(30,4)::text FROM usage_aggregates WHERE customer_id=$1 AND metric_key=$2`, cust, metric).Scan(&v)
		return v
	}
	post := func(path, ct, body string) (int, map[string]any) {
		code, out := st.call(t, "POST", path, "", ct, []byte(body))
		var m map[string]any
		_ = json.Unmarshal(out, &m)
		return code, m
	}

	t.Run("JSON lines map fields and count a re-sent file once", func(t *testing.T) {
		body := `{"req":"a1","acct":"` + cust + `","bytes":100}
{"req":"a2","acct":"` + cust + `","bytes":50}
{"req":"a3","acct":"","bytes":7}
`
		q := "/v1/events/lines?id=req&subject=acct&type_name=bytes_out&value=bytes"
		code, s := post(q, "application/x-ndjson", body)
		require.Equal(t, http.StatusOK, code)
		assert.EqualValues(t, 3, s["received"])
		assert.EqualValues(t, 2, s["accepted"])
		assert.EqualValues(t, 1, s["rejected"], "the record with no customer is reported, not lost silently")
		assert.Contains(t, s["errors"].([]any)[0], "record 3")

		eventually(t, 10*time.Second, "counted", func() bool { return sum("bytes_out") == "150.0000" })

		_, s = post(q, "application/x-ndjson", body)
		assert.EqualValues(t, 2, s["duplicate"], "the same file again is duplicates")
		time.Sleep(300 * time.Millisecond)
		assert.Equal(t, "150.0000", sum("bytes_out"))
	})

	t.Run("a JSON array works like lines", func(t *testing.T) {
		code, s := post("/v1/events/lines?id=hash&subject=who&type_name=logins", "application/json",
			`[{"who":"`+cust+`","n":1},{"who":"`+cust+`","n":2}]`)
		require.Equal(t, http.StatusOK, code)
		assert.EqualValues(t, 2, s["accepted"])
	})

	t.Run("a mapping without an id is refused", func(t *testing.T) {
		code, _ := post("/v1/events/lines?subject=acct&type_name=x", "application/json", `{"acct":"a"}`)
		assert.Equal(t, http.StatusBadRequest, code)
	})

	otlp := func(pod, nano string) string {
		return `{"resourceMetrics":[{"resource":{"attributes":[{"key":"service.instance.id","value":{"stringValue":"` + pod + `"}}]},
		"scopeMetrics":[{"metrics":[{"name":"llm_tokens","sum":{"aggregationTemporality":1,"dataPoints":[
		{"attributes":[{"key":"customer_id","value":{"stringValue":"` + cust + `"}}],"timeUnixNano":"` + nano + `","asInt":"1000"}]}}]}]}]}`
	}
	now := time.Now().UnixNano()

	t.Run("OTLP metrics are counted and a retried export counts once", func(t *testing.T) {
		stamp := strconv.FormatInt(now, 10)
		code, _ := post("/v1/otlp/v1/metrics", "application/json", otlp("pod-1", stamp))
		require.Equal(t, http.StatusOK, code)
		eventually(t, 10*time.Second, "counted", func() bool { return sum("llm_tokens") == "1000.0000" })

		code, _ = post("/v1/otlp/v1/metrics", "application/json", otlp("pod-1", stamp))
		require.Equal(t, http.StatusOK, code)
		time.Sleep(300 * time.Millisecond)
		assert.Equal(t, "1000.0000", sum("llm_tokens"), "the collector retried: same ids, one count")

		code, _ = post("/v1/otlp/v1/metrics", "application/json", otlp("pod-2", stamp))
		require.Equal(t, http.StatusOK, code)
		eventually(t, 10*time.Second, "second pod counted", func() bool { return sum("llm_tokens") == "2000.0000" })
	})

	t.Run("OTLP protobuf and cumulative sums are refused with a reason", func(t *testing.T) {
		code, m := post("/v1/otlp/v1/metrics", "application/x-protobuf", "x")
		assert.Equal(t, http.StatusUnsupportedMediaType, code)
		assert.Contains(t, m["error"].(map[string]any)["message"], "json")

		code, m = post("/v1/otlp/v1/metrics", "application/json",
			`{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"c","sum":{"aggregationTemporality":2,"dataPoints":[
			{"attributes":[{"key":"customer_id","value":{"stringValue":"x"}}],"asInt":"5"}]}}]}]}]}`)
		assert.Equal(t, http.StatusBadRequest, code)
		assert.Contains(t, m["error"].(map[string]any)["message"], "cumulative")
	})
}

func TestSQLSourceConnector(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	ctx := context.Background()
	dsn := st.db.Config().ConnConfig.ConnString()
	cust := st.nextID("sqlcust")

	_, err := st.db.Exec(ctx, `CREATE TABLE usage_log (id BIGSERIAL PRIMARY KEY, acct TEXT NOT NULL, tokens INT NOT NULL)`)
	require.NoError(t, err)
	insert := func(n int) {
		for i := 0; i < n; i++ {
			_, err := st.db.Exec(ctx, `INSERT INTO usage_log (acct, tokens) VALUES ($1, 10)`, cust)
			require.NoError(t, err)
		}
	}
	total := func() string {
		var v string
		_ = st.db.QueryRow(ctx, `SELECT COALESCE(sum(agg_value),0)::numeric(30,2)::text FROM usage_aggregates WHERE customer_id=$1 AND metric_key='sql_tokens'`, cust).Scan(&v)
		return v
	}
	create := func(in map[string]any) (int, map[string]any) { return st.json(t, "POST", "/v1/connectors/sql", in) }

	good := map[string]any{
		"name": "usage-log", "dsn": dsn, "query": "SELECT id, acct, tokens FROM usage_log", "cursor_column": "id",
		"mapping": map[string]any{"id": "id", "subject": "acct", "type_name": "sql_tokens", "value": "tokens"},
	}

	t.Run("bad input is refused before anything is saved", func(t *testing.T) {
		bad := func(patch map[string]any) {
			in := map[string]any{}
			for k, v := range good {
				in[k] = v
			}
			for k, v := range patch {
				in[k] = v
			}
			code, _ := create(in)
			assert.Equal(t, http.StatusBadRequest, code, "%v", patch)
		}
		bad(map[string]any{"dsn": "mysql://x"})
		bad(map[string]any{"query": "SELECT 1; DROP TABLE usage_log"})
		bad(map[string]any{"cursor_column": "id; --"})
		bad(map[string]any{"query": "SELECT * FROM table_that_does_not_exist"})
		bad(map[string]any{"mapping": map[string]any{"subject": "acct", "type_name": "x"}})
		assert.Equal(t, 0, st.count(t, `SELECT count(*) FROM sql_sources`))
	})

	insert(3)
	code, src := create(good)
	require.Equal(t, http.StatusCreated, code, "%v", src)
	id := src["id"].(string)
	assert.NotContains(t, src, "dsn", "the connection string is never returned")
	var stored string
	require.NoError(t, st.db.QueryRow(ctx, `SELECT dsn_enc FROM sql_sources WHERE id=$1`, id).Scan(&stored))
	assert.NotContains(t, stored, "postgres://", "stored encrypted")

	run := func() map[string]any {
		code, s := st.json(t, "POST", "/v1/connectors/sql/"+id+"/run", nil)
		require.Equal(t, http.StatusOK, code, "%v", s)
		return s
	}

	t.Run("first run reads every row", func(t *testing.T) {
		s := run()
		assert.EqualValues(t, 3, s["accepted"])
		eventually(t, 10*time.Second, "counted", func() bool { return total() == "30.00" })
	})

	t.Run("later rows are picked up and the row at the cursor is not counted twice", func(t *testing.T) {
		insert(2)
		s := run()
		assert.EqualValues(t, 2, s["accepted"])
		assert.EqualValues(t, 1, s["duplicate"], "the last row is read again by design and deduplicated by its id")
		eventually(t, 10*time.Second, "counted", func() bool { return total() == "50.00" })
		s = run()
		assert.EqualValues(t, 0, s["accepted"])
		time.Sleep(200 * time.Millisecond)
		assert.Equal(t, "50.00", total())
	})

	t.Run("listed with its position, deleted on request", func(t *testing.T) {
		_, out := st.json(t, "GET", "/v1/connectors/sql", nil)
		row := out["data"].([]any)[0].(map[string]any)
		assert.Equal(t, "usage-log", row["name"])
		assert.NotEmpty(t, row["cursor"])
		code, _ := st.json(t, "DELETE", "/v1/connectors/sql/"+id, nil)
		assert.Equal(t, http.StatusNoContent, code)
		code, _ = st.json(t, "POST", "/v1/connectors/sql/"+id+"/run", nil)
		assert.Equal(t, http.StatusNotFound, code)
	})
}
