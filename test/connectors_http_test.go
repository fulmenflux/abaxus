package test

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	connectorsdomain "github.com/abaxus/abaxus-api/internal/domains/connectors"
	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	colmetrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/protobuf/proto"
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

	t.Run("an unsupported content type and cumulative sums are refused with a reason", func(t *testing.T) {
		code, m := post("/v1/otlp/v1/metrics", "text/plain", "x")
		assert.Equal(t, http.StatusUnsupportedMediaType, code)
		assert.Contains(t, m["error"].(map[string]any)["message"], "protobuf")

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

	t.Run("the background loop claims and polls a due source", func(t *testing.T) {
		in := map[string]any{}
		for k, v := range good {
			in[k] = v
		}
		in["name"] = "loop"
		in["mapping"] = map[string]any{"id": "id", "subject": "acct", "type_name": "sql_tokens_loop", "value": "tokens"}
		code, src := create(in)
		require.Equal(t, http.StatusCreated, code, "%v", src)
		loopCtx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); connectorsdomain.New(st.capp).SQL().Run(loopCtx) }()
		defer func() { stop(); <-done }()
		eventually(t, 20*time.Second, "polled by the loop", func() bool {
			var rows int64
			var cursor *string
			err := st.db.QueryRow(ctx, `SELECT last_rows, cursor_value FROM sql_sources WHERE id=$1`, src["id"]).Scan(&rows, &cursor)
			return err == nil && rows == 5 && cursor != nil && *cursor == "5"
		})
	})

	t.Run("polls reuse the connection to the source database", func(t *testing.T) {
		const app = "abaxus_sql_reuse_test"
		sep := "?"
		if strings.Contains(dsn, "?") {
			sep = "&"
		}
		in := map[string]any{}
		for k, v := range good {
			in[k] = v
		}
		in["name"], in["dsn"] = "reuse", dsn+sep+"application_name="+app
		in["mapping"] = map[string]any{"id": "id", "subject": "acct", "type_name": "sql_tokens_reuse", "value": "tokens"}
		code, src := create(in)
		require.Equal(t, http.StatusCreated, code, "%v", src)
		backends := func() []int {
			rows, err := st.db.Query(ctx, `SELECT pid FROM pg_stat_activity WHERE application_name = $1 ORDER BY pid`, app)
			require.NoError(t, err)
			defer rows.Close()
			var pids []int
			for rows.Next() {
				var pid int
				require.NoError(t, rows.Scan(&pid))
				pids = append(pids, pid)
			}
			return pids
		}
		var first []int
		for i := range 3 {
			code, s := st.json(t, "POST", "/v1/connectors/sql/"+src["id"].(string)+"/run", nil)
			require.Equal(t, http.StatusOK, code, "%v", s)
			pids := backends()
			require.Len(t, pids, 1, "run %d: one connection stays open between polls", i+1)
			if first == nil {
				first = pids
			}
			assert.Equal(t, first, pids, "run %d: the same connection", i+1)
		}
	})
}

func TestOTLPProtobuf(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	ctx := context.Background()
	cust := st.nextID("otlp-pb")

	point := func(nano uint64, v int64) *metricspb.NumberDataPoint {
		return &metricspb.NumberDataPoint{
			TimeUnixNano: nano,
			Value:        &metricspb.NumberDataPoint_AsInt{AsInt: v},
			Attributes: []*commonpb.KeyValue{
				{Key: "customer_id", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: cust}}},
			},
		}
	}
	req := &colmetrics.ExportMetricsServiceRequest{ResourceMetrics: []*metricspb.ResourceMetrics{{
		ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{
			{Name: "pb_tokens", Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
				AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA,
				DataPoints:             []*metricspb.NumberDataPoint{point(uint64(time.Now().UnixNano()), 700)},
			}}},
			{Name: "pb_cumulative", Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
				AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
				DataPoints:             []*metricspb.NumberDataPoint{point(uint64(time.Now().UnixNano()), 5)},
			}}},
		}}},
	}}}
	body, err := proto.Marshal(req)
	require.NoError(t, err)

	total := func() string {
		var v string
		_ = st.db.QueryRow(ctx, `SELECT COALESCE(sum(agg_value),0)::numeric(30,2)::text FROM usage_aggregates WHERE customer_id=$1 AND metric_key='pb_tokens'`, cust).Scan(&v)
		return v
	}

	t.Run("a protobuf export is counted and answered in protobuf", func(t *testing.T) {
		code, out := st.call(t, "POST", "/v1/otlp/v1/metrics", "", "application/x-protobuf", body)
		require.Equal(t, http.StatusOK, code)
		var resp colmetrics.ExportMetricsServiceResponse
		require.NoError(t, proto.Unmarshal(out, &resp))
		require.NotNil(t, resp.PartialSuccess, "the cumulative sum is reported as rejected")
		assert.EqualValues(t, 1, resp.PartialSuccess.RejectedDataPoints+0*1)
		assert.Contains(t, resp.PartialSuccess.ErrorMessage, "cumulative")
		eventually(t, 10*time.Second, "counted", func() bool { return total() == "700.00" })
	})

	t.Run("a retried protobuf export counts once", func(t *testing.T) {
		code, _ := st.call(t, "POST", "/v1/otlp/v1/metrics", "", "application/x-protobuf", body)
		require.Equal(t, http.StatusOK, code)
		time.Sleep(300 * time.Millisecond)
		assert.Equal(t, "700.00", total())
	})

	t.Run("gzip, which collectors use by default", func(t *testing.T) {
		var buf bytes.Buffer
		zw := gzip.NewWriter(&buf)
		_, _ = zw.Write(body)
		require.NoError(t, zw.Close())
		hreq := httptest.NewRequest(http.MethodPost, "/v1/otlp/v1/metrics", &buf)
		hreq.Header.Set("Authorization", "Bearer "+testMasterKey)
		hreq.Header.Set("Content-Type", "application/x-protobuf")
		hreq.Header.Set("Content-Encoding", "gzip")
		resp, err := st.app.Test(hreq, 20000)
		require.NoError(t, err)
		defer resp.Body.Close()
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		time.Sleep(300 * time.Millisecond)
		assert.Equal(t, "700.00", total(), "same ids, still one count")
	})

	t.Run("garbage protobuf is a 400", func(t *testing.T) {
		code, _ := st.call(t, "POST", "/v1/otlp/v1/metrics", "", "application/x-protobuf", []byte{0xff, 0xff, 0xff})
		assert.Equal(t, http.StatusBadRequest, code)
	})
}

func TestFileDropConnector(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	ctx := context.Background()
	cust := st.nextID("file")

	total := func() string {
		var v string
		_ = st.db.QueryRow(ctx, `SELECT COALESCE(sum(agg_value),0)::numeric(30,2)::text FROM usage_aggregates WHERE customer_id=$1 AND metric_key='file_units'`, cust).Scan(&v)
		return v
	}
	good := map[string]any{"name": "drop", "folder": "usage_drop",
		"mapping": map[string]any{"id": "rid", "subject": "acct", "type_name": "file_units", "value": "n"}}

	t.Run("a folder name is a name, not a path", func(t *testing.T) {
		for _, f := range []string{"../etc", "a/b", "", ".hidden", "/abs"} {
			in := map[string]any{"name": "x", "folder": f, "mapping": good["mapping"]}
			code, _ := st.json(t, "POST", "/v1/connectors/files", in)
			assert.Equal(t, http.StatusBadRequest, code, f)
		}
	})

	code, src := st.json(t, "POST", "/v1/connectors/files", good)
	require.Equal(t, http.StatusCreated, code, "%v", src)
	id := src["id"].(string)
	dir := filepath.Join(st.drop, "usage_drop")
	for _, d := range []string{"", "processed", "failed"} {
		_, err := os.Stat(filepath.Join(dir, d))
		require.NoError(t, err, "folder %q is created", d)
	}

	drop := func(name, body string, age time.Duration) {
		p := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(p, []byte(body), 0o640))
		old := time.Now().Add(-age)
		require.NoError(t, os.Chtimes(p, old, old))
	}
	run := func() map[string]any {
		code, s := st.json(t, "POST", "/v1/connectors/files/"+id+"/run", nil)
		require.Equal(t, http.StatusOK, code, "%v", s)
		return s
	}
	exists := func(p string) bool { _, err := os.Stat(filepath.Join(dir, p)); return err == nil }

	t.Run("a settled file is ingested and moved to processed", func(t *testing.T) {
		drop("a.ndjson", `{"rid":"f1","acct":"`+cust+`","n":5}`+"\n"+`{"rid":"f2","acct":"`+cust+`","n":7}`+"\n"+`{"rid":"f3","n":1}`+"\n", time.Minute)
		s := run()
		assert.EqualValues(t, 2, s["accepted"])
		assert.EqualValues(t, 1, s["rejected"], "the record with no customer is reported")
		eventually(t, 10*time.Second, "counted", func() bool { return total() == "12.00" })
		assert.False(t, exists("a.ndjson"))
		assert.True(t, exists("processed/a.ndjson"))
	})

	t.Run("the same file dropped again counts nothing twice", func(t *testing.T) {
		drop("a2.ndjson", `{"rid":"f1","acct":"`+cust+`","n":5}`+"\n", time.Minute)
		s := run()
		assert.EqualValues(t, 1, s["duplicate"])
		time.Sleep(200 * time.Millisecond)
		assert.Equal(t, "12.00", total())
	})

	t.Run("a file still being written is left alone", func(t *testing.T) {
		drop("fresh.ndjson", `{"rid":"f9","acct":"`+cust+`","n":1}`+"\n", 0)
		run()
		assert.True(t, exists("fresh.ndjson"), "too new: it may still be written")
	})

	t.Run("a broken file goes to failed with the reason beside it", func(t *testing.T) {
		drop("broken.ndjson", "this is not json\n", time.Minute)
		run()
		assert.False(t, exists("broken.ndjson"))
		assert.True(t, exists("failed/broken.ndjson"))
		b, err := os.ReadFile(filepath.Join(dir, "failed", "broken.ndjson.error.txt"))
		require.NoError(t, err)
		assert.Contains(t, string(b), "record 1")
	})

	t.Run("a JSON array file works and other files are ignored", func(t *testing.T) {
		drop("arr.json", `[{"rid":"g1","acct":"`+cust+`","n":3}]`, time.Minute)
		drop("notes.txt", "ignore me", time.Minute)
		s := run()
		assert.EqualValues(t, 1, s["accepted"])
		assert.True(t, exists("notes.txt"))
	})

	t.Run("the background loop claims and polls a due source", func(t *testing.T) {
		// The source was run by hand above; make it due again.
		_, err := st.db.Exec(ctx, `UPDATE file_sources SET last_run_at = NULL WHERE id = $1`, id)
		require.NoError(t, err)
		drop("loop.ndjson", `{"rid":"l1","acct":"`+cust+`","n":4}`+"\n", time.Minute)
		loopCtx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); connectorsdomain.New(st.capp).Files().Run(loopCtx) }()
		defer func() { stop(); <-done }()
		eventually(t, 15*time.Second, "moved to processed by the loop", func() bool { return exists("processed/loop.ndjson") })
		eventually(t, 10*time.Second, "stored", func() bool {
			return st.count(t, `SELECT count(*) FROM events WHERE id = 'l1' AND subject = $1`, cust) == 1
		})
	})

	t.Run("listed, then deleted", func(t *testing.T) {
		_, out := st.json(t, "GET", "/v1/connectors/files", nil)
		assert.Equal(t, true, out["enabled"])
		code, _ := st.json(t, "DELETE", "/v1/connectors/files/"+id, nil)
		assert.Equal(t, http.StatusNoContent, code)
	})
}

func TestSQLSourceMySQL(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	ctx := context.Background()

	ctr, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "mysql:8.4",
			ExposedPorts: []string{"3306/tcp"},
			Env:          map[string]string{"MYSQL_ROOT_PASSWORD": "pw", "MYSQL_DATABASE": "app"},
			WaitingFor: wait.ForAll(
				wait.ForLog("port: 3306  MySQL Community Server").WithStartupTimeout(3*time.Minute),
				wait.ForListeningPort("3306/tcp"),
			),
		},
		Started: true,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ctr.Terminate(context.Background()) })
	host, err := ctr.Host(ctx)
	require.NoError(t, err)
	port, err := ctr.MappedPort(ctx, "3306/tcp")
	require.NoError(t, err)

	var db *sql.DB
	require.Eventually(t, func() bool {
		var err error
		db, err = sql.Open("mysql", fmt.Sprintf("root:pw@tcp(%s:%s)/app", host, port.Port()))
		return err == nil && db.PingContext(ctx) == nil
	}, 60*time.Second, time.Second)
	defer db.Close()
	_, err = db.ExecContext(ctx, `CREATE TABLE usage_log (id BIGINT AUTO_INCREMENT PRIMARY KEY, acct VARCHAR(64) NOT NULL, tokens DECIMAL(12,2) NOT NULL, ts DATETIME NOT NULL)`)
	require.NoError(t, err)
	cust := st.nextID("mysql")
	for i := 0; i < 3; i++ {
		_, err = db.ExecContext(ctx, `INSERT INTO usage_log (acct, tokens, ts) VALUES (?, 10.50, UTC_TIMESTAMP())`, cust)
		require.NoError(t, err)
	}

	code, src := st.json(t, "POST", "/v1/connectors/sql", map[string]any{
		"name": "mysql-usage", "dsn": fmt.Sprintf("mysql://root:pw@%s:%s/app", host, port.Port()),
		"query": "SELECT id, acct, tokens, ts FROM usage_log", "cursor_column": "id",
		"mapping": map[string]any{"id": "id", "subject": "acct", "type_name": "mysql_tokens", "value": "tokens", "time": "ts"},
	})
	require.Equal(t, http.StatusCreated, code, "%v", src)
	id := src["id"].(string)
	run := func() map[string]any {
		code, s := st.json(t, "POST", "/v1/connectors/sql/"+id+"/run", nil)
		require.Equal(t, http.StatusOK, code, "%v", s)
		return s
	}
	total := func() string {
		var v string
		_ = st.db.QueryRow(ctx, `SELECT COALESCE(sum(agg_value),0)::numeric(30,2)::text FROM usage_aggregates WHERE customer_id=$1 AND metric_key='mysql_tokens'`, cust).Scan(&v)
		return v
	}

	assert.EqualValues(t, 3, run()["accepted"])
	eventually(t, 10*time.Second, "counted", func() bool { return total() == "31.50" })

	_, err = db.ExecContext(ctx, `INSERT INTO usage_log (acct, tokens, ts) VALUES (?, 1.00, UTC_TIMESTAMP())`, cust)
	require.NoError(t, err)
	s := run()
	assert.EqualValues(t, 1, s["accepted"])
	assert.EqualValues(t, 1, s["duplicate"], "the row at the position is read again and deduplicated")
	eventually(t, 10*time.Second, "counted", func() bool { return total() == "32.50" })

	t.Run("a write cannot get through", func(t *testing.T) {
		code, _ := st.json(t, "POST", "/v1/connectors/sql", map[string]any{
			"name": "mysql-bad", "dsn": fmt.Sprintf("mysql://root:pw@%s:%s/app", host, port.Port()),
			"query": "SELECT * FROM missing_table", "cursor_column": "id",
			"mapping": map[string]any{"id": "id", "subject": "acct", "type_name": "x"},
		})
		assert.Equal(t, http.StatusBadRequest, code, "the test run proves the query before saving")
	})
}
