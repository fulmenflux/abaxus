// Command abaxus-bench drives an ABAXUS API with a repeatable workload and
// verifies, from the database, that every event was counted exactly once.
//
//	abaxus-bench -scenario rest-batch -events 200000 -concurrency 32 -batch 500
//
// Environment: BENCH_API_URL, BENCH_API_KEY, BENCH_DATABASE_URL.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/bench"
	"github.com/jackc/pgx/v5/pgxpool"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	var (
		scenario    = flag.String("scenario", "rest-single", "scenario name, or 'all'")
		events      = flag.Int("events", 20000, "distinct events to send")
		concurrency = flag.Int("concurrency", 32, "parallel client workers")
		batch       = flag.Int("batch", 500, "events per request (batch scenarios)")
		customers   = flag.Int("customers", 100, "distinct customers to spread usage over")
		copies      = flag.Int("copies", 5, "times each event is sent (duplicates scenario)")
		drain       = flag.Duration("drain", 120*time.Second, "max wait for aggregates to catch up")
		out         = flag.String("out", "", "write the JSON report to this file")
		retry       = flag.Bool("retry", false, "retry failed requests until acknowledged, like a real producer (failure drills)")
		reset       = flag.Bool("reset", false, "TRUNCATE the event tables before each scenario (benchmark databases only)")
	)
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	client := bench.NewClient(env("BENCH_API_URL", "http://localhost:8080"), env("BENCH_API_KEY", "master_dev_key_change_me"), *concurrency)
	client.Retry = *retry
	readyCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	if err := client.WaitReady(readyCtx); err != nil {
		fatal(err)
	}
	cancel()

	db, err := pgxpool.New(ctx, env("BENCH_DATABASE_URL", "postgres://billing:billing@localhost:5432/billing?sslmode=disable"))
	if err != nil {
		fatal(err)
	}
	defer db.Close()
	verifier := &bench.Verifier{DB: db}

	names := []string{*scenario}
	if *scenario == "all" {
		names = names[:0]
		for n := range bench.Scenarios {
			names = append(names, n)
		}
		sort.Strings(names)
	}

	var reports []bench.Report
	failed := false
	for _, n := range names {
		s, ok := bench.Scenarios[n]
		if !ok {
			fatal(fmt.Errorf("unknown scenario %q", n))
		}
		if *reset {
			if err := verifier.Reset(ctx); err != nil {
				fatal(fmt.Errorf("reset: %w", err))
			}
		}
		cfg := bench.Config{
			RunID:       fmt.Sprintf("b%d-%s", time.Now().UnixNano()%1_000_000_000, strings.ReplaceAll(n, "-", "")),
			Events:      *events,
			Concurrency: *concurrency,
			BatchSize:   *batch,
			Customers:   *customers,
			Copies:      *copies,
			DrainWait:   *drain,
		}
		r, err := bench.Execute(ctx, s, client, verifier, cfg)
		if err != nil {
			fatal(err)
		}
		reports = append(reports, r)
		printReport(r)
		if len(r.Violations) > 0 {
			failed = true
		}
	}

	if *out != "" {
		b, _ := json.MarshalIndent(reports, "", "  ")
		if err := os.WriteFile(*out, b, 0o644); err != nil {
			fatal(err)
		}
	}
	if failed {
		os.Exit(2)
	}
}

func printReport(r bench.Report) {
	fmt.Printf("\n== %s ==\n", r.Scenario)
	fmt.Printf("sent %d events in %d requests (%d transport errors, %d non-2xx)\n", r.Sent, r.Requests, r.Errors, r.NonAccepted)
	fmt.Printf("ack     %9.0f events/s over %.2fs   latency p50 %s p95 %s p99 %s max %s\n",
		r.AckEventsPerSec, r.AckSeconds, r.Latency.P50, r.Latency.P95, r.Latency.P99, r.Latency.Max)
	fmt.Printf("e2e     %9.0f events/s (aggregates caught up %.2fs after the last ack)\n", r.E2EEventsPerSec, r.DrainSeconds)
	fmt.Printf("stored  events=%d aggregate_count=%d aggregate_value=%s quarantined=%d queue_pending=%d queue_failed=%d\n",
		r.Stored.Events, r.Stored.AggregateCount, r.Stored.AggregateValue, r.Stored.Quarantined, r.Stored.QueuePending, r.Stored.QueueFailed)
	if len(r.Violations) == 0 {
		fmt.Println("correctness: PASS")
		return
	}
	fmt.Println("correctness: FAIL")
	for _, v := range r.Violations {
		fmt.Println("  -", v)
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "abaxus-bench:", err)
	os.Exit(1)
}
