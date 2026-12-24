// chbench measures ClickHouse as the ABAXUS event store (decision 6b of
// knowledge/05.performance-plan.md). It is a measurement tool, not product
// code: standard library only, rows are encoded as RowBinary and sent over the
// HTTP interface, so the generator costs little and no driver is involved.
//
//	chbench init    [-codec lz4|zstd]            create the events table
//	chbench insert  -rows N -workers W -batch B  sustained insert
//	chbench stats                                parts, bytes per event, per column
//	chbench query                                recompute and drill-down timings
//	chbench fresh                                time until an insert is queryable
//	chbench replay  -rows N                      kill-and-replay idempotency drill
package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/big"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	dry   = new(bool)
	hosts = flag.String("hosts", "http://localhost:18123", "comma separated ClickHouse HTTP endpoints (shards)")
	user  = flag.String("user", "bench", "")
	pass  = flag.String("password", "bench", "")
	db    = flag.String("db", "abaxus", "")
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: chbench init|insert|stats|query|fresh|replay [flags]")
		os.Exit(2)
	}
	cmd := os.Args[1]
	fs := flag.CommandLine
	switch cmd {
	case "init":
		codec := fs.String("codec", "lz4", "default column codec: lz4 or zstd")
		table := fs.String("table", "events", "")
		parse(fs)
		initTable(*table, *codec)
	case "insert":
		rows := fs.Int("rows", 10_000_000, "events to insert")
		workers := fs.Int("workers", 8, "parallel inserters")
		batch := fs.Int("batch", 100_000, "rows per INSERT")
		cust := fs.Int("customers", 1000, "distinct customers")
		table := fs.String("table", "events", "")
		async := fs.Bool("async", false, "async_insert=1, wait_for_async_insert=1")
		dryF := fs.Bool("dry", false, "encode only, send nothing: the generator's own ceiling")
		out := fs.String("out", "", "JSON report path")
		parse(fs)
		*dry = *dryF
		insert(*table, *rows, *workers, *batch, *cust, *async, *out)
	case "stats":
		table := fs.String("table", "events", "")
		parse(fs)
		stats(*table)
	case "query":
		table := fs.String("table", "events", "")
		parse(fs)
		queries(*table)
	case "fresh":
		table := fs.String("table", "events", "")
		parse(fs)
		fresh(*table)
	case "replay":
		rows := fs.Int("rows", 3_000_000, "rows in the replayed batch")
		container := fs.String("container", "abaxus-ch-ch1-1", "docker container to kill")
		parse(fs)
		replay(*rows, *container)
	default:
		fmt.Fprintln(os.Stderr, "unknown command", cmd)
		os.Exit(2)
	}
}

func parse(fs *flag.FlagSet) {
	if err := fs.Parse(os.Args[2:]); err != nil {
		os.Exit(2)
	}
}

func endpoints() []string { return strings.Split(*hosts, ",") }

var httpc = &http.Client{Timeout: 10 * time.Minute, Transport: &http.Transport{
	MaxIdleConns: 256, MaxIdleConnsPerHost: 256, MaxConnsPerHost: 256, DisableCompression: true,
}}

// exec runs a statement or query. Returns the body and the X-ClickHouse-Summary.
func run(host, query string, body io.Reader, settings map[string]string) (string, map[string]string, error) {
	q := url.Values{}
	q.Set("database", *db)
	for k, v := range settings {
		q.Set(k, v)
	}
	var u string
	if body == nil {
		u = host + "/?" + q.Encode()
		body = strings.NewReader(query)
	} else {
		q.Set("query", query)
		u = host + "/?" + q.Encode()
	}
	req, _ := http.NewRequest(http.MethodPost, u, body)
	req.SetBasicAuth(*user, *pass)
	resp, err := httpc.Do(req)
	if err != nil {
		return "", nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return "", nil, fmt.Errorf("clickhouse %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	sum := map[string]string{}
	_ = json.Unmarshal([]byte(resp.Header.Get("X-ClickHouse-Summary")), &sum)
	return strings.TrimSpace(string(b)), sum, nil
}

func must(s string, _ map[string]string, err error) string {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
	return s
}

// ── schema ───────────────────────────────────────────────────────────────────

func initTable(table, codec string) {
	h := endpoints()[0]
	cd := ""
	if codec == "zstd" {
		cd = " CODEC(ZSTD(3))"
	}
	for _, h := range endpoints() {
		must(run(h, "CREATE DATABASE IF NOT EXISTS "+*db, nil, nil))
		must(run(h, "DROP TABLE IF EXISTS "+table, nil, nil))
		must(run(h, fmt.Sprintf(`CREATE TABLE %s (
  project_id      LowCardinality(String)%[2]s,
  subject         String%[2]s,
  type            LowCardinality(String)%[2]s,
  event_time      DateTime64(3)%[2]s,
  id              String%[2]s,
  seq             String%[2]s,
  source          LowCardinality(String)%[2]s,
  specversion     LowCardinality(String)%[2]s,
  subscription_id String%[2]s,
  value           Decimal(38, 12)%[2]s,
  received_at     DateTime64(3)%[2]s,
  properties      String%[2]s
) ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (project_id, subject, type, event_time)
SETTINGS non_replicated_deduplication_window = 10000`, table, cd), nil, nil))
	}
	fmt.Println("created", table, "codec", codec, "on", len(endpoints()), "node(s); first:", h)
}

// ── generator ────────────────────────────────────────────────────────────────

const crock = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

var models = []string{"small", "medium", "large", "xl"}
var regions = []string{"eu", "us", "ap", "sa", "af"}
var metrics = []string{"api.requests", "tokens.in", "tokens.out", "storage.gb", "seats", "jobs.run", "bytes.egress", "emails.sent"}

func appendStr(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func rnd32(b []byte, r *rand.Rand, n int) []byte {
	for i := 0; i < n; i++ {
		b = append(b, crock[r.IntN(32)])
	}
	return b
}

var pow12 = new(big.Int).Exp(big.NewInt(10), big.NewInt(12), nil)

// month is the span the events are spread over, so one run fills one partition.
var (
	monthStart = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	monthMs    = int64(30 * 24 * 3600 * 1000)
)

// encodeBatch writes events [first, first+n) of a run of total events. Events
// arrive in time order, as live traffic does; ids and customers are spread.
func encodeBatch(buf []byte, r *rand.Rand, first, n, total, customers int) []byte {
	buf = buf[:0]
	var tmp []byte
	for i := first; i < first+n; i++ {
		cust := (i * 2654435761) % customers
		ms := monthStart.UnixMilli() + int64(float64(i)/float64(total)*float64(monthMs))
		buf = appendStr(buf, "proj_default")
		tmp = fmt.Appendf(tmp[:0], "cust-%d", cust)
		buf = appendStr(buf, string(tmp))
		buf = appendStr(buf, metrics[(i/3)%len(metrics)])
		buf = binary.LittleEndian.AppendUint64(buf, uint64(ms))
		tmp = append(tmp[:0], "evt-"...)
		tmp = rnd32(tmp, r, 16)
		buf = appendStr(buf, string(tmp))
		tmp = tmp[:0]
		for k := 9; k >= 0; k-- { // 10 timestamp chars + 16 random: ULID-shaped
			tmp = append(tmp, crock[(ms>>(uint(k)*5))&31])
		}
		tmp = rnd32(tmp, r, 16)
		buf = appendStr(buf, string(tmp))
		buf = appendStr(buf, "abaxus-bench")
		buf = appendStr(buf, "1.0")
		tmp = fmt.Appendf(tmp[:0], "sub-%d", cust)
		buf = appendStr(buf, string(tmp))
		// Decimal(38,12) is an Int128, little endian.
		v := new(big.Int).Mul(big.NewInt(int64(1+r.IntN(100))), pow12)
		var le [16]byte
		vb := v.Bytes() // big endian
		for j := 0; j < len(vb); j++ {
			le[j] = vb[len(vb)-1-j]
		}
		buf = append(buf, le[:]...)
		buf = binary.LittleEndian.AppendUint64(buf, uint64(ms+int64(r.IntN(900))))
		tmp = fmt.Appendf(tmp[:0], `{"model":"%s","region":"%s","direction":"%s"}`,
			models[r.IntN(len(models))], regions[r.IntN(len(regions))], []string{"in", "out"}[r.IntN(2)])
		buf = appendStr(buf, string(tmp))
	}
	return buf
}

// ── insert ───────────────────────────────────────────────────────────────────

type insertReport struct {
	Rows, Workers, Batch int
	Hosts                int
	Async                bool
	Seconds              float64
	RowsPerSec           float64
	BytesPerRowWire      float64
	Errors               int64
	BatchLatencyMs       map[string]float64
	PartsAtEnd           string
}

func insert(table string, rows, workers, batch, customers int, async bool, out string) {
	hs := endpoints()
	settings := map[string]string{}
	if async {
		settings["async_insert"], settings["wait_for_async_insert"] = "1", "1"
	}
	var next, done, errs, wire atomic.Int64
	var mu sync.Mutex
	var lat []float64
	start := time.Now()
	stop := make(chan struct{})
	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		var last int64
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				d := done.Load()
				fmt.Printf("  %6.0fs  %12d rows  %9.0f rows/s (last 5s)  parts=%s\n", time.Since(start).Seconds(), d,
					float64(d-last)/5, partCount(hs[0], table))
				last = d
			}
		}
	}()
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(w)+1, 99))
			var buf []byte
			for {
				first := int(next.Add(int64(batch))) - batch
				if first >= rows {
					return
				}
				n := min(batch, rows-first)
				buf = encodeBatch(buf, r, first, n, rows, customers)
				t0 := time.Now()
				if *dry {
					done.Add(int64(n))
					continue
				}
				_, _, err := run(hs[(first/batch)%len(hs)], "INSERT INTO "+table+" FORMAT RowBinary", bytes.NewReader(buf), settings)
				if err != nil {
					errs.Add(1)
					fmt.Fprintln(os.Stderr, "insert error:", err)
					continue
				}
				wire.Add(int64(len(buf)))
				done.Add(int64(n))
				mu.Lock()
				lat = append(lat, float64(time.Since(t0).Milliseconds()))
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	close(stop)
	el := time.Since(start).Seconds()
	sort.Float64s(lat)
	pct := func(p float64) float64 {
		if len(lat) == 0 {
			return 0
		}
		return lat[min(len(lat)-1, int(p*float64(len(lat))))]
	}
	rep := insertReport{Rows: int(done.Load()), Workers: workers, Batch: batch, Hosts: len(hs), Async: async, Seconds: el,
		RowsPerSec: float64(done.Load()) / el, BytesPerRowWire: float64(wire.Load()) / float64(max(1, done.Load())), Errors: errs.Load(),
		BatchLatencyMs: map[string]float64{"p50": pct(.5), "p95": pct(.95), "p99": pct(.99), "max": pct(1)}, PartsAtEnd: partCount(hs[0], table)}
	fmt.Printf("inserted %d rows in %.1fs = %.0f rows/s  (workers=%d batch=%d nodes=%d async=%v, errors=%d)\n",
		rep.Rows, el, rep.RowsPerSec, workers, batch, len(hs), async, rep.Errors)
	fmt.Printf("batch latency ms p50=%.0f p95=%.0f p99=%.0f   wire bytes/row=%.1f   active parts at end=%s\n",
		rep.BatchLatencyMs["p50"], rep.BatchLatencyMs["p95"], rep.BatchLatencyMs["p99"], rep.BytesPerRowWire, rep.PartsAtEnd)
	if out != "" {
		b, _ := json.MarshalIndent(rep, "", "  ")
		_ = os.WriteFile(out, b, 0o644)
	}
}

func partCount(host, table string) string {
	s, _, err := run(host, fmt.Sprintf("SELECT count() FROM system.parts WHERE database='%s' AND table='%s' AND active", *db, table), nil, nil)
	if err != nil {
		return "?"
	}
	return s
}

// ── stats ────────────────────────────────────────────────────────────────────

func stats(table string) {
	h := endpoints()[0]
	// Let merges settle first: bytes per event is a steady-state figure.
	for i := 0; i < 120; i++ {
		n := must(run(h, "SELECT count() FROM system.merges", nil, nil))
		if n == "0" {
			break
		}
		time.Sleep(time.Second)
	}
	fmt.Println(must(run(h, fmt.Sprintf(`SELECT
  sum(rows) AS total_rows, count() AS parts,
  formatReadableSize(sum(data_compressed_bytes)) AS compressed,
  formatReadableSize(sum(data_uncompressed_bytes)) AS uncompressed,
  round(sum(data_compressed_bytes)/sum(rows),2) AS compressed_bytes_per_event,
  round(sum(data_uncompressed_bytes)/sum(rows),2) AS uncompressed_bytes_per_event,
  round(sum(data_uncompressed_bytes)/sum(data_compressed_bytes),2) AS ratio
FROM system.parts WHERE database='%s' AND table='%s' AND active FORMAT Vertical`, *db, table), nil, nil)))
	fmt.Println(must(run(h, fmt.Sprintf(`SELECT column, type,
  round(sum(column_data_compressed_bytes)/ (SELECT sum(rows) FROM system.parts WHERE database='%[1]s' AND table='%[2]s' AND active),2) AS compressed_bytes_per_event,
  round(sum(column_data_uncompressed_bytes)/ (SELECT sum(rows) FROM system.parts WHERE database='%[1]s' AND table='%[2]s' AND active),2) AS uncompressed_per_event
FROM system.parts_columns WHERE database='%[1]s' AND table='%[2]s' AND active GROUP BY column, type ORDER BY sum(column_data_compressed_bytes) DESC FORMAT PrettyCompactMonoBlock`, *db, table), nil, nil)))
}

// ── queries ──────────────────────────────────────────────────────────────────

func queries(table string) {
	h := endpoints()[0]
	period := "event_time >= '2026-12-01 00:00:00' AND event_time < '2027-01-01 00:00:00'"
	pick := strings.Fields(must(run(h, "SELECT subject, type, count() c FROM "+table+" GROUP BY subject, type ORDER BY c DESC LIMIT 1 FORMAT TSV", nil, nil)))
	groups := must(run(h, "SELECT uniqExact(subject, type) FROM "+table, nil, nil))
	subj, mtype := pick[0], pick[1]
	fmt.Printf("%s (customer, metric) groups; recompute target %s / %s with %s events\n", groups, subj, mtype, pick[2])
	cust := "project_id='proj_default' AND subject='" + subj + "' AND type='" + mtype + "'"
	type q struct{ name, sql string }
	qs := []q{
		{"customer-month sum+count (exact recompute)", fmt.Sprintf("SELECT count(), sum(value) FROM %s WHERE %s AND %s", table, cust, period)},
		{"customer-month unique_count (exact, property)", fmt.Sprintf("SELECT uniqExact(JSONExtractString(properties,'region')) FROM %s WHERE %s AND %s", table, cust, period)},
		{"customer-month p95 (exact)", fmt.Sprintf("SELECT quantileExact(0.95)(value) FROM %s WHERE %s AND %s", table, cust, period)},
		{"customer, all metrics, month", fmt.Sprintf("SELECT type, count(), sum(value) FROM %s WHERE project_id='proj_default' AND subject='"+subj+"' AND %s GROUP BY type", table, period)},
		{"drill-down: last 50 events of a customer", fmt.Sprintf("SELECT id, type, value, event_time FROM %s WHERE project_id='proj_default' AND subject='"+subj+"' ORDER BY event_time DESC LIMIT 50", table)},
		{"project-month recompute (all customers x metrics)", fmt.Sprintf("SELECT subject, type, count(), sum(value) FROM %s WHERE project_id='proj_default' AND %s GROUP BY subject, type FORMAT Null", table, period)},
		{"project-month unique_count per customer+metric", fmt.Sprintf("SELECT subject, type, uniqExact(JSONExtractString(properties,'region')) FROM %s WHERE project_id='proj_default' AND %s GROUP BY subject, type FORMAT Null", table, period)},
		{"export one customer-month (all columns)", fmt.Sprintf("SELECT * FROM %s WHERE %s AND %s FORMAT Null", table, cust, period)},
	}
	total := must(run(h, "SELECT count() FROM "+table, nil, nil))
	fmt.Printf("table %s: %s rows\n", table, total)
	fmt.Printf("%-52s %9s %9s %14s %12s\n", "query", "best ms", "median ms", "rows read", "MB read")
	for _, x := range qs {
		var ts []float64
		var sum map[string]string
		for i := 0; i < 5; i++ {
			t0 := time.Now()
			_, s, err := run(h, x.sql, nil, map[string]string{"use_query_cache": "0"})
			if err != nil {
				fmt.Printf("%-52s ERROR %v\n", x.name, err)
				break
			}
			ts = append(ts, float64(time.Since(t0).Microseconds())/1000)
			sum = s
		}
		if len(ts) == 0 {
			continue
		}
		sort.Float64s(ts)
		var mb float64
		fmt.Sscan(sum["read_bytes"], &mb)
		fmt.Printf("%-52s %9.1f %9.1f %14s %12.1f\n", x.name, ts[0], ts[len(ts)/2], sum["read_rows"], mb/1e6)
	}
}

// ── freshness ────────────────────────────────────────────────────────────────

func fresh(table string) {
	h := endpoints()[0]
	for _, mode := range []struct {
		name string
		set  map[string]string
	}{
		{"synchronous insert", nil},
		{"async_insert, wait_for_async_insert=1", map[string]string{"async_insert": "1", "wait_for_async_insert": "1"}},
	} {
		var ts []float64
		for i := 0; i < 40; i++ {
			const customers = 1 << 40
			idx := int(time.Now().UnixNano()%1_000_000_000) + i
			subj := fmt.Sprintf("cust-%d", (idx*2654435761)%customers)
			r := rand.New(rand.NewPCG(uint64(i), 7))
			buf := encodeBatch(nil, r, idx, 1, 1_000_000_000, customers)
			t0 := time.Now()
			must(run(h, "INSERT INTO "+table+" FORMAT RowBinary", bytes.NewReader(buf), mode.set))
			for must(run(h, "SELECT count() FROM "+table+" WHERE project_id='proj_default' AND subject='"+subj+"'", nil, nil)) == "0" {
			}
			ts = append(ts, float64(time.Since(t0).Microseconds())/1000)
			time.Sleep(20 * time.Millisecond)
		}
		sort.Float64s(ts)
		fmt.Printf("%-42s insert returned and row visible: p50 %.1f ms  p95 %.1f ms  max %.1f ms\n", mode.name, ts[len(ts)/2], ts[int(.95*float64(len(ts)))], ts[len(ts)-1])
	}
}

// ── replay drill ─────────────────────────────────────────────────────────────

// replay kills the server during a large INSERT carrying a deduplication
// token, restarts it, replays the same batch with the same token, and checks
// the table holds the batch exactly once.
func replay(rows int, container string) {
	h := endpoints()[0]
	const t = "events_replay"
	initTable(t, "lz4")
	r := rand.New(rand.NewPCG(5, 5))
	buf := encodeBatch(nil, r, 0, rows, rows, 500)
	set := map[string]string{
		"insert_deduplicate": "1", "insert_deduplication_token": "batch-0001",
		"max_insert_block_size": "500000", "min_insert_block_size_rows": "500000", "min_insert_block_size_bytes": "0",
	}
	count := func() string { return must(run(h, "SELECT count() FROM "+t, nil, nil)) }

	// 1. Same batch, same token, sent twice with no failure.
	t0 := time.Now()
	must(run(h, "INSERT INTO "+t+" FORMAT RowBinary", bytes.NewReader(buf), set))
	took := time.Since(t0)
	c1 := count()
	must(run(h, "INSERT INTO "+t+" FORMAT RowBinary", bytes.NewReader(buf), set))
	fmt.Printf("replay without failure: rows after first send %s, after second send %s (batch is %d)\n", c1, count(), rows)

	// 2. Kill during the insert, then replay.
	ok, bad := 0, 0
	fracs := []float64{0.2, 0.4, 0.6, 0.8, 0.9, 0.95, 1.0, 1.05}
	for trial := 1; trial <= len(fracs); trial++ {
		must(run(h, "TRUNCATE TABLE "+t, nil, nil))
		set["insert_deduplication_token"] = fmt.Sprintf("batch-kill-%d", trial)
		done := make(chan error, 1)
		go func() {
			_, _, err := run(h, "INSERT INTO "+t+" FORMAT RowBinary", bytes.NewReader(buf), set)
			done <- err
		}()
		time.Sleep(time.Duration(fracs[trial-1] * float64(took)))
		_ = exec.Command("docker", "kill", container).Run()
		sendErr := <-done
		_ = exec.Command("docker", "start", container).Run()
		waitUp(h)
		partial := count()
		// The producer does not know whether the batch landed: it replays.
		for {
			if _, _, err := run(h, "INSERT INTO "+t+" FORMAT RowBinary", bytes.NewReader(buf), set); err == nil {
				break
			}
			time.Sleep(time.Second)
		}
		final := count()
		verdict := "EXACT"
		if final != fmt.Sprint(rows) {
			verdict = "WRONG"
			bad++
		} else {
			ok++
		}
		fmt.Printf("kill trial %d at %3.0f%% of a normal insert: send error=%v  rows visible after restart=%s  after replay=%s  -> %s\n", trial, fracs[trial-1]*100, sendErr != nil, partial, final, verdict)
	}
	fmt.Printf("replay drill: %d exact, %d wrong\n", ok, bad)
}

func waitUp(h string) {
	for i := 0; i < 120; i++ {
		req, _ := http.NewRequest("GET", h+"/ping", nil)
		if resp, err := httpc.Do(req); err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == 200 {
				return
			}
		}
		time.Sleep(time.Second)
	}
}
