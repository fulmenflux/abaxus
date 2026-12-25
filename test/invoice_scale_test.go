package test

import (
	"context"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domains/invoices"
	"github.com/abaxus/abaxus-api/internal/server"
	"github.com/stretchr/testify/require"
)

// TestInvoicingStatementsDoNotGrowWithCustomers pins the set-based reads:
// with nothing left to bill, a bulk run and an auto-invoicing pass cost the
// same few statements whatever the number of customers and months. The
// per-customer code cost 4 statements per customer for bulk and one per
// subscription-month for auto (81 and 481 here).
func TestInvoicingStatementsDoNotGrowWithCustomers(t *testing.T) {
	bulk, auto := invoicingSteadyState(t, 20)
	require.Equal(t, 5, bulk, "bulk: customers, open invoices, subscriptions, last periods, existing keys")
	require.Equal(t, 2, auto, "auto: subscriptions, existing keys")
}

// TestInvoicingScale measures the same steady state at a chosen size. It is
// a measurement, not a check, and runs only when INVOICE_SCALE is set:
//
//	INVOICE_SCALE=2000 go test ./test -run TestInvoicingScale -v
func TestInvoicingScale(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("INVOICE_SCALE"))
	if n <= 0 {
		t.Skip("set INVOICE_SCALE to measure invoicing at that many customers")
	}
	invoicingSteadyState(t, n)
}

// invoicingSteadyState runs both invoicing paths through a statement-counting
// pool over n customers, each with one subscription started 24 months ago,
// every past month already auto-invoiced and this month already
// bulk-invoiced. Nothing is left to bill, so the figures are the cost of
// finding that out. It returns the statements each path ran.
func invoicingSteadyState(t *testing.T, n int) (bulkStatements, autoStatements int) {
	t.Helper()
	st := startIngestStacks(t)["direct"]
	ctx := context.Background()
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := st.db.Exec(ctx, sql, args...)
		require.NoError(t, err, sql)
	}
	now := time.Now().UTC()
	thisMonth := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	start := thisMonth.AddDate(-2, 0, 0)
	exec(`INSERT INTO price_plans (id, version, currency, definition) VALUES ('p_scale','v1','EUR','{"charges":[{"key":"base","model":"flat_fee","properties":{"amount":"1"}}]}')`)
	exec(`INSERT INTO customers (id, name) SELECT 'sc_' || g, 'c' FROM generate_series(1, $1) g`, n)
	exec(`INSERT INTO subscriptions (id, customer_id, plan_id, plan_version, start_date, billing_anchor)
		SELECT 'ss_' || g, 'sc_' || g, 'p_scale', 'v1', $2, 1 FROM generate_series(1, $1) g`, n, start)
	// Every finished month auto-invoiced, and this month bulk-invoiced (paid).
	exec(`INSERT INTO invoices (id, customer_id, period_start, period_end, currency, total_amount, status, source, idempotency_key)
		SELECT 'ia_' || g || '_' || m, 'sc_' || g, $2::timestamptz + make_interval(months => m), $2::timestamptz + make_interval(months => m + 1),
		       'EUR', 1, 'paid', 'auto', 'auto_ss_' || g || '_' || to_char($2::timestamptz + make_interval(months => m), 'YYYY-MM')
		  FROM generate_series(1, $1) g, generate_series(0, 23) m`, n, start)
	exec(`INSERT INTO invoices (id, customer_id, period_start, period_end, currency, total_amount, status, source, idempotency_key)
		SELECT 'ib_' || g, 'sc_' || g, $2::timestamptz, $3::timestamptz, 'EUR', 1, 'paid', 'manual',
		       'bulk_sc_' || g || '_ss_' || g || '_' || to_char($3::timestamptz, 'YYYY-MM')
		  FROM generate_series(1, $1) g`, n, thisMonth.AddDate(0, -1, 0), thisMonth)
	exec(`ANALYZE`)

	pool, counter := countedPool(t, st.db)
	app := *st.capp
	app.DB = pool
	web := server.Build(&app)
	traced := &ingestStack{mode: "traced", app: web, db: pool}

	counter.reset()
	t0 := time.Now()
	code, body := traced.json(t, http.MethodPost, "/v1/invoices/bulk", map[string]any{"cutoff_date": thisMonth.Format(time.RFC3339)})
	require.Equal(t, http.StatusOK, code, "%v", body)
	bulkStatements = len(counter.runs)
	t.Logf("bulk: customers=%d created=%v skipped_existing=%v statements=%d took=%s",
		n, body["created"], body["skipped_existing"], bulkStatements, time.Since(t0).Round(time.Millisecond))
	require.EqualValues(t, 0, body["created"])
	require.EqualValues(t, n, body["skipped_existing"])

	counter.reset()
	wctx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	t0 = time.Now()
	go func() { defer close(done); invoices.NewWorker(&app).Start(wctx) }()
	// The worker runs once immediately, then waits an hour: the pass is over
	// when the statement count stops moving.
	last := -1
	for {
		time.Sleep(200 * time.Millisecond)
		counter.mu.Lock()
		cur := len(counter.runs)
		counter.mu.Unlock()
		if cur == last {
			break
		}
		last = cur
	}
	took := time.Since(t0) - 200*time.Millisecond
	stop()
	<-done
	t.Logf("auto: subscriptions=%d months=24 statements=%d took=%s", n, last, took.Round(time.Millisecond))
	require.Equal(t, 24*n+n, st.count(t, `SELECT count(*) FROM invoices`), "nothing new was billed")
	return bulkStatements, last
}
