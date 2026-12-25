package test

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/invoices"
	"github.com/stretchr/testify/require"
)

// The golden invoicing test pins what bulk invoicing (POST /v1/invoices/bulk)
// and the hourly auto-invoicing worker produce from a fixed data set: which
// customers and periods are invoiced, the amounts and line items, the
// numbers, and what is skipped and why. It was recorded from the code before
// the set-based rewrite of step 13 (R-07), which must leave it unchanged.
//
// To record it again after an intended change:
//
//	UPDATE_GOLDEN=1 go test ./test -run TestInvoicingGolden
const invoicingGoldenFile = "testdata/invoicing_golden.json"

type goldenLine struct {
	Charge   string `json:"charge"`
	Quantity string `json:"quantity"`
	Amount   string `json:"amount"`
}

type goldenBilling struct {
	Subscription string       `json:"subscription"`
	Amount       string       `json:"amount"`
	Lines        []goldenLine `json:"lines"`
}

type goldenInvoice struct {
	Key         string          `json:"key"`
	Customer    string          `json:"customer"`
	Number      string          `json:"number"`
	Source      string          `json:"source"`
	Status      string          `json:"status"`
	PeriodStart string          `json:"period_start"`
	PeriodEnd   string          `json:"period_end"`
	Currency    string          `json:"currency"`
	Total       string          `json:"total"`
	Billings    []goldenBilling `json:"billings"`
}

type goldenBulk struct {
	Created         int      `json:"created"`
	SkippedZero     int      `json:"skipped_zero"`
	SkippedExisting int      `json:"skipped_existing"`
	Errors          []string `json:"errors"`
	Customers       []string `json:"customers"` // of the invoices created, in the order returned
}

type invoicingGolden struct {
	BulkFirst  goldenBulk      `json:"bulk_first"`
	BulkSecond goldenBulk      `json:"bulk_second"`
	Invoices   []goldenInvoice `json:"invoices"` // every invoice at the end, by key
}

func TestInvoicingGolden(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	ctx := context.Background()
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := st.db.Exec(ctx, sql, args...)
		require.NoError(t, err, sql)
	}

	// Plans: usage on m_calls (tiered) and m_gb (per unit), and a flat fee.
	exec(`INSERT INTO metrics (key, display_name, aggregation_type) VALUES ('m_calls','calls','sum'), ('m_gb','gb','max')`)
	exec(`INSERT INTO price_plans (id, version, currency, definition) VALUES
		('p_usage','v1','EUR','{"charges":[{"key":"calls","metric_key":"m_calls","model":"tiered","properties":{"tiers":[{"up_to":100,"unit_amount":"0.10"},{"up_to":null,"unit_amount":"0.05"}]}},{"key":"gb","metric_key":"m_gb","model":"per_unit","properties":{"unit_amount":"2.5"}}]}'),
		('p_flat','v1','EUR','{"charges":[{"key":"base","model":"flat_fee","properties":{"amount":"19"}}]}'),
		('p_free','v1','EUR','{"charges":[{"key":"calls","metric_key":"m_calls","model":"per_unit","properties":{"unit_amount":"0"}}]}')`)

	exec(`INSERT INTO customers (id, name, status) VALUES
		('g_two_subs','Two subscriptions','active'),
		('g_prior','Invoiced before','active'),
		('g_issued','Unpaid invoice open','active'),
		('g_zero','Nothing to bill','active'),
		('g_nosub','No subscription','active'),
		('g_gone','Archived','inactive'),
		('g_flat','Flat fee only','active')`)

	oct := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	nov := oct.AddDate(0, 1, 0)
	dec := nov.AddDate(0, 1, 0)
	sub := func(id, cust, plan string, start time.Time, status string) {
		exec(`INSERT INTO subscriptions (id, customer_id, plan_id, plan_version, start_date, billing_anchor, status)
			VALUES ($1,$2,$3,'v1',$4,1,$5)`, id, cust, plan, start, status)
	}
	sub("s_two_a", "g_two_subs", "p_usage", oct, "active")
	sub("s_two_b", "g_two_subs", "p_flat", nov.Add(36*time.Hour), "active")
	sub("s_prior", "g_prior", "p_usage", oct, "active")
	sub("s_issued", "g_issued", "p_usage", oct, "active")
	sub("s_zero", "g_zero", "p_free", oct, "active")
	sub("s_gone", "g_gone", "p_flat", oct, "active")
	sub("s_flat", "g_flat", "p_flat", nov, "active")
	sub("s_cancelled", "g_flat", "p_usage", oct, "cancelled")

	seq := 0
	event := func(cust, subID, metric, value string, at time.Time) {
		seq++
		exec(`INSERT INTO events (seq, id, source, specversion, type, subject, subscription_id, value, event_time, received_at)
			VALUES ($1,$1,'src','1.0',$2,$3,$4,$5::numeric,$6,$6)`,
			"gold-"+time.Duration(seq).String(), metric, cust, subID, value, at)
	}
	for i := range 30 {
		at := oct.Add(time.Duration(i*20+1) * time.Hour)
		for _, c := range [][2]string{{"g_two_subs", "s_two_a"}, {"g_prior", "s_prior"}, {"g_issued", "s_issued"}, {"g_zero", "s_zero"}} {
			event(c[0], c[1], "m_calls", "7", at)
			event(c[0], c[1], "m_gb", time.Duration(i%9).String()[:1], at)
		}
	}
	// A prior paid invoice for g_prior ending on 1 November, an open one for g_issued.
	exec(`INSERT INTO invoices (id, customer_id, period_start, period_end, currency, total_amount, status, source, idempotency_key)
		VALUES ('inv_prior','g_prior',$1,$2,'EUR',10,'paid','manual','prior-key'),
		       ('inv_open','g_issued',$1,$2,'EUR',10,'issued','manual','open-key')`, oct, nov)

	bulk := func() goldenBulk {
		code, body := st.json(t, http.MethodPost, "/v1/invoices/bulk", map[string]any{"cutoff_date": dec.Format(time.RFC3339)})
		require.Equal(t, http.StatusOK, code, "%v", body)
		raw, err := json.Marshal(body)
		require.NoError(t, err)
		var res domain.BulkInvoiceResult
		require.NoError(t, json.Unmarshal(raw, &res))
		g := goldenBulk{Created: res.Created, SkippedZero: res.SkippedZero, SkippedExisting: res.SkippedExisting,
			Errors: []string{}, Customers: []string{}}
		for _, e := range res.Errors {
			g.Errors = append(g.Errors, e.CustomerID+": "+e.Error)
		}
		for _, inv := range res.Invoices {
			g.Customers = append(g.Customers, inv.CustomerID)
		}
		return g
	}

	var got invoicingGolden
	got.BulkFirst = bulk()
	got.BulkSecond = bulk()

	// Auto-invoicing: one pass of the worker over every active subscription,
	// then a second pass that must add nothing.
	autoPass := func() {
		wctx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); invoices.NewWorker(st.capp).Start(wctx) }()
		before := -1
		eventually(t, 30*time.Second, "auto-invoicing pass settled", func() bool {
			n := st.count(t, `SELECT count(*) FROM invoices WHERE source = 'auto'`)
			settled := n == before
			before = n
			if !settled {
				time.Sleep(500 * time.Millisecond)
			}
			return settled
		})
		stop()
		<-done
	}
	autoPass()
	afterFirst := st.count(t, `SELECT count(*) FROM invoices`)
	autoPass()
	require.Equal(t, afterFirst, st.count(t, `SELECT count(*) FROM invoices`), "a second auto pass adds nothing")

	rows, err := st.db.Query(ctx, `
		SELECT idempotency_key, customer_id, COALESCE(number,''), source, status, period_start, period_end, currency,
		       total_amount::text, billings
		  FROM invoices ORDER BY idempotency_key`)
	require.NoError(t, err)
	for rows.Next() {
		var g goldenInvoice
		var ps, pe time.Time
		var billings []domain.InvoiceSubscriptionBilling
		require.NoError(t, rows.Scan(&g.Key, &g.Customer, &g.Number, &g.Source, &g.Status, &ps, &pe, &g.Currency, &g.Total, &billings))
		g.PeriodStart, g.PeriodEnd = ps.UTC().Format(time.RFC3339), pe.UTC().Format(time.RFC3339)
		g.Billings = []goldenBilling{}
		for _, b := range billings {
			gb := goldenBilling{Subscription: b.SubscriptionID, Amount: b.Amount.String(), Lines: []goldenLine{}}
			for _, li := range b.LineItems {
				gb.Lines = append(gb.Lines, goldenLine{Charge: li.ChargeKey, Quantity: li.Quantity.String(), Amount: li.Amount.String()})
			}
			g.Billings = append(g.Billings, gb)
		}
		got.Invoices = append(got.Invoices, g)
	}
	rows.Close()
	require.NoError(t, rows.Err())

	gotJSON, err := json.MarshalIndent(got, "", "  ")
	require.NoError(t, err)
	gotJSON = append(gotJSON, '\n')
	if os.Getenv("UPDATE_GOLDEN") != "" {
		require.NoError(t, os.MkdirAll(filepath.Dir(invoicingGoldenFile), 0o755))
		require.NoError(t, os.WriteFile(invoicingGoldenFile, gotJSON, 0o644))
		t.Logf("recorded %s", invoicingGoldenFile)
		return
	}
	want, err := os.ReadFile(invoicingGoldenFile)
	require.NoError(t, err, "record the golden file first: UPDATE_GOLDEN=1")
	require.Equal(t, string(want), string(gotJSON))
}
