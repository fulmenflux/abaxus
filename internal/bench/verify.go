package bench

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
)

// Verifier reads the database directly to check what the API actually stored,
// independent of what it acknowledged.
type Verifier struct {
	DB *pgxpool.Pool
}

// Totals is what the database holds for one run.
type Totals struct {
	Events         int64           `json:"events"`
	AggregateCount int64           `json:"aggregate_event_count"`
	AggregateValue decimal.Decimal `json:"aggregate_value"`
	Quarantined    int64           `json:"quarantined"`
	QueuePending   int64           `json:"queue_pending"`
	QueueFailed    int64           `json:"queue_failed"`
}

// Read returns the stored totals for every customer whose id starts with
// prefix. Runs are isolated by giving each a unique prefix.
func (v *Verifier) Read(ctx context.Context, prefix string) (Totals, error) {
	var t Totals
	like := prefix + "%"
	if err := v.DB.QueryRow(ctx, `SELECT count(*) FROM events WHERE subject LIKE $1`, like).Scan(&t.Events); err != nil {
		return t, fmt.Errorf("count events: %w", err)
	}
	if err := v.DB.QueryRow(ctx,
		`SELECT COALESCE(sum(event_count),0), COALESCE(sum(agg_value),0) FROM usage_aggregates WHERE customer_id LIKE $1`,
		like).Scan(&t.AggregateCount, &t.AggregateValue); err != nil {
		return t, fmt.Errorf("sum aggregates: %w", err)
	}
	if err := v.DB.QueryRow(ctx, `SELECT count(*) FROM quarantined_events WHERE subject LIKE $1`, like).Scan(&t.Quarantined); err != nil {
		return t, fmt.Errorf("count quarantined: %w", err)
	}
	if err := v.DB.QueryRow(ctx,
		`SELECT count(*) FILTER (WHERE status IN ('pending','processing')), count(*) FILTER (WHERE status = 'failed') FROM event_queue`,
	).Scan(&t.QueuePending, &t.QueueFailed); err != nil {
		return t, fmt.Errorf("queue state: %w", err)
	}
	return t, nil
}

// WaitDrained polls until the aggregates account for want events or timeout
// passes. It returns the time it took, which is the freshness lag of the
// slowest event in the run.
func (v *Verifier) WaitDrained(ctx context.Context, prefix string, want int64, eventsOnly bool, timeout time.Duration) (time.Duration, Totals, error) {
	start := time.Now()
	deadline := start.Add(timeout)
	for {
		t, err := v.Read(ctx, prefix)
		if err != nil {
			return time.Since(start), t, err
		}
		seen := t.AggregateCount
		if eventsOnly {
			seen = t.Events
		}
		if seen >= want {
			return time.Since(start), t, nil
		}
		if time.Now().After(deadline) {
			return time.Since(start), t, nil
		}
		select {
		case <-ctx.Done():
			return time.Since(start), t, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// resetTables are the tables a benchmark run writes to. Tables that do not
// exist in the version under test (older schemas) are skipped.
var resetTables = []string{"events", "idempotency_keys", "usage_aggregates", "event_queue", "quarantined_events", "ingest_anomalies"}

// Reset empties every benchmark table that exists. It is destructive, so the
// command only calls it when asked with -reset.
func (v *Verifier) Reset(ctx context.Context) error {
	for _, t := range resetTables {
		var exists bool
		if err := v.DB.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, t).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			continue
		}
		if _, err := v.DB.Exec(ctx, `TRUNCATE `+t); err != nil {
			return fmt.Errorf("truncate %s: %w", t, err)
		}
	}
	return nil
}
