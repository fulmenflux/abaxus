package test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/budgets"
	"github.com/abaxus/abaxus-api/internal/domains/invoices"
	"github.com/abaxus/abaxus-api/internal/portability"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestProjectMovesBetweenInstances is the portability promise: export a
// project from one instance, import it into another, and it keeps operating.
func TestProjectMovesBetweenInstances(t *testing.T) {
	stacks := startIngestStacks(t)
	src, dst := stacks["direct"], stacks["queued"] // two separate databases
	ctx := context.Background()

	// ── A project with a bit of everything, on the source ────────────────────
	code, _ := src.json(t, "POST", "/v1/metrics", map[string]any{"key": "it.requests", "display_name": "Requests", "aggregation_type": "sum"})
	require.Equal(t, http.StatusCreated, code)
	code, _ = src.json(t, "POST", "/v1/price-plans", map[string]any{"id": "pro", "name": "Pro", "currency": "EUR",
		"charges": []map[string]any{{"key": "calls", "metric_key": "it.requests", "model": "per_unit", "properties": map[string]any{"unit_amount": "0.01"}}}})
	require.Equal(t, http.StatusCreated, code)
	code, _ = src.json(t, "POST", "/v1/customers", map[string]any{"id": "cust_mv", "name": "Mover GmbH"})
	require.Equal(t, http.StatusCreated, code)
	code, _ = src.json(t, "POST", "/v1/subscriptions", map[string]any{"customer_id": "cust_mv", "plan_id": "pro", "start_date": "2026-01-01T00:00:00Z"})
	require.Equal(t, http.StatusCreated, code)

	for i, v := range []int{10, 20, 30, 40} {
		code, _ := src.post(t, "/v1/events", map[string]any{"id": "mv-" + string(rune('a'+i)), "type": "it.requests", "subject": "cust_mv",
			"data": map[string]any{"value": v, "subscription_id": ""}})
		require.Equal(t, http.StatusAccepted, code)
	}
	eventually(t, 10*time.Second, "source usage", func() bool {
		return src.count(t, `SELECT count(*) FROM usage_aggregates WHERE customer_id='cust_mv' AND agg_value=100`) == 1
	})

	code, _ = src.json(t, "POST", "/v1/budgets", map[string]any{"customer_id": "cust_mv", "metric_key": "it.requests", "limit": "120"})
	require.Equal(t, http.StatusOK, code)
	fired, err := budgets.NewService(src.db, nil, zerologNop()).Evaluate(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, fired, "100 of 120 is past 50 and 80")

	st := src.json
	_ = st
	for _, d := range []string{"50", "25"} {
		code, _ = src.json(t, "POST", "/v1/wallets/cust_mv/grant", map[string]any{"amount": d, "currency": "EUR", "reference": "g" + d})
		require.Equal(t, http.StatusCreated, code)
	}
	code, _ = src.json(t, "POST", "/v1/wallets/cust_mv/debit", map[string]any{"amount": "15"})
	require.Equal(t, http.StatusCreated, code)

	repo := invoices.NewPostgresRepository(src.db)
	var lastNumber string
	for _, k := range []string{"a", "b", "c"} {
		inv, err := repo.Insert(ctx, invoices.InvoiceInsertInput{CustomerID: "cust_mv", Currency: "EUR", Source: "manual", IdempotencyKey: "mv-" + k,
			Total: decimal.NewFromInt(100), PeriodStart: time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), PeriodEnd: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC),
			Billings: []domain.InvoiceSubscriptionBilling{}})
		require.NoError(t, err)
		lastNumber = inv.Number
	}
	require.Equal(t, "INV-000003", lastNumber)

	// ── Export from the source ───────────────────────────────────────────────
	status, bundle := src.call(t, "GET", "/v1/export", "", "", nil)
	require.Equal(t, http.StatusOK, status)
	require.True(t, bytes.HasPrefix(bundle, []byte(`{"kind":"header"`)))
	parsed, err := portability.Read(bytes.NewReader(bundle))
	require.NoError(t, err, "a fresh export verifies")
	assert.Equal(t, 4, parsed.Footer.Counts[portability.KindEvent])
	assert.Equal(t, 3, parsed.Footer.Counts[portability.KindInvoice])

	// ── The target instance has its own project ──────────────────────────────
	_, p := dst.json(t, "POST", "/v1/projects", map[string]any{"name": "imported"})
	target := p["id"].(string)

	t.Run("a dry run reports and changes nothing", func(t *testing.T) {
		rep, err := portability.Import(ctx, dst.db, target, parsed, true)
		require.NoError(t, err)
		assert.True(t, rep.OK())
		assert.False(t, rep.Committed)
		assert.Equal(t, 4, rep.Kinds[portability.KindEvent].Added)
		assert.Equal(t, 0, dst.count(t, `SELECT count(*) FROM events WHERE project_id=$1`, target))
		assert.Equal(t, 0, dst.count(t, `SELECT count(*) FROM customers WHERE project_id=$1`, target))
	})

	t.Run("import loads everything and verifies it", func(t *testing.T) {
		rep, err := portability.Import(ctx, dst.db, target, parsed, false)
		require.NoError(t, err)
		assert.True(t, rep.Committed)
		for _, c := range rep.Checks {
			assert.True(t, c.OK, "%s %s", c.Name, c.Detail)
		}
		assert.Equal(t, 4, dst.count(t, `SELECT count(*) FROM events WHERE project_id=$1`, target))
		assert.Equal(t, 1, dst.count(t, `SELECT count(*) FROM subscriptions WHERE project_id=$1`, target))
		assert.Equal(t, 3, dst.count(t, `SELECT count(*) FROM invoices WHERE project_id=$1 AND number IS NOT NULL`, target))
		assert.Equal(t, 1, dst.count(t, `SELECT count(*) FROM usage_aggregates WHERE project_id=$1 AND agg_value=100`, target), "usage is counted, once")
	})

	t.Run("importing again changes nothing", func(t *testing.T) {
		rep, err := portability.Import(ctx, dst.db, target, parsed, false)
		require.NoError(t, err)
		for kind, k := range rep.Kinds {
			assert.Zero(t, k.Added, "%s added again", kind)
		}
		assert.Equal(t, 4, dst.count(t, `SELECT count(*) FROM events WHERE project_id=$1`, target))
		assert.Equal(t, 1, dst.count(t, `SELECT count(*) FROM usage_aggregates WHERE project_id=$1 AND agg_value=100`, target), "no double count")
		var bal decimal.Decimal
		require.NoError(t, dst.db.QueryRow(ctx, `SELECT sum(amount) FROM wallet_ledger WHERE project_id=$1 AND customer_id='cust_mv'`, target).Scan(&bal))
		assert.Equal(t, "60", bal.String(), "50 + 25 - 15, not doubled")
		// The running balance agrees with the ledger, and the ledger keeps
		// the source's order (it is loaded in batches).
		_, srcWallet := src.json(t, "GET", "/v1/wallets/cust_mv", nil)
		code, dstOut := dst.call(t, "GET", "/v1/wallets/cust_mv", target, "", nil)
		require.Equal(t, http.StatusOK, code)
		dstWallet := jsonMap(dstOut)
		assert.Equal(t, "60", dstWallet["balance"])
		amounts := func(w map[string]any) (out []any) {
			for _, e := range w["entries"].([]any) {
				out = append(out, e.(map[string]any)["amount"])
			}
			return out
		}
		assert.Equal(t, amounts(srcWallet), amounts(dstWallet))
	})

	t.Run("the imported project keeps operating", func(t *testing.T) {
		// Resending an imported event is a duplicate, with a different payload a conflict.
		send := func(v int) (int, map[string]any) {
			b := []byte(`{"id":"mv-a","type":"it.requests","subject":"cust_mv","data":{"value":` + string(rune('0'+v/10)) + `0}}`)
			code, out := dst.call(t, "POST", "/v1/events", target, "application/json", b)
			return code, jsonMap(out)
		}
		code, body := send(10)
		assert.Equal(t, http.StatusAccepted, code)
		assert.Equal(t, true, body["idempotent"], "the event already exists here")
		code, _ = send(90)
		assert.Equal(t, http.StatusConflict, code)

		// Budget alerts that fired at the source do not fire again.
		n, err := budgets.NewService(dst.db, nil, zerologNop()).Evaluate(ctx)
		require.NoError(t, err)
		assert.Zero(t, n)

		// New events count on top, and the next invoice continues the series.
		code, _ = dst.call(t, "POST", "/v1/events", target, "application/json",
			[]byte(`{"id":"new-1","type":"it.requests","subject":"cust_mv","data":{"value":5}}`))
		assert.Equal(t, http.StatusAccepted, code)
		eventually(t, 10*time.Second, "new usage added", func() bool {
			return dst.count(t, `SELECT count(*) FROM usage_aggregates WHERE project_id=$1 AND agg_value=105`, target) == 1
		})
		inv, err := invoices.NewPostgresRepository(dst.db).Insert(withProject(ctx, target), invoices.InvoiceInsertInput{
			CustomerID: "cust_mv", Currency: "EUR", Source: "manual", IdempotencyKey: "after-import", Total: decimal.NewFromInt(1),
			PeriodStart: time.Now(), PeriodEnd: time.Now(), Billings: []domain.InvoiceSubscriptionBilling{}})
		require.NoError(t, err)
		assert.Equal(t, "INV-000004", inv.Number, "numbering continues, no gap and no repeat")

		// Wallet still refuses to overspend.
		code, _ = dst.call(t, "POST", "/v1/wallets/cust_mv/debit", target, "application/json", []byte(`{"amount":"61"}`))
		assert.Equal(t, http.StatusPaymentRequired, code)
	})

	t.Run("a damaged, truncated or newer bundle is refused", func(t *testing.T) {
		tampered := bytes.Replace(bundle, []byte(`"value":"10`), []byte(`"value":"99`), 1)
		if bytes.Equal(tampered, bundle) {
			tampered = bytes.Replace(bundle, []byte(`mv-a`), []byte(`mv-z`), 1)
		}
		_, err := portability.Read(bytes.NewReader(tampered))
		assert.ErrorIs(t, err, portability.ErrCorrupt)

		lines := strings.Split(strings.TrimSpace(string(bundle)), "\n")
		_, err = portability.Read(strings.NewReader(strings.Join(lines[:len(lines)-1], "\n") + "\n"))
		assert.ErrorIs(t, err, portability.ErrIncomplete)

		newer := strings.Replace(string(bundle), `"version":1`, `"version":99`, 1)
		_, err = portability.Read(strings.NewReader(newer))
		assert.ErrorIs(t, err, portability.ErrNewer)

		_, err = portability.Read(strings.NewReader("not a bundle\n"))
		assert.ErrorIs(t, err, portability.ErrNotABundle)
	})

	t.Run("importing into a project that does not exist is refused", func(t *testing.T) {
		_, err := portability.Import(ctx, dst.db, "proj_missing", parsed, false)
		assert.ErrorIs(t, err, portability.ErrTargetMissing)
	})

	t.Run("import over HTTP", func(t *testing.T) {
		newProject := func() string {
			_, p := dst.json(t, "POST", "/v1/projects", map[string]any{"name": dst.nextID("http-import")})
			return p["id"].(string)
		}
		post := func(project, q string, body []byte) (int, map[string]any) {
			code, out := dst.call(t, "POST", "/v1/import"+q, project, "application/x-ndjson", body)
			return code, jsonMap(out)
		}

		// A bundle of events only, so it clashes with nothing in this instance.
		var buf bytes.Buffer
		w, err := portability.NewWriter(&buf, "elsewhere", time.Now())
		require.NoError(t, err)
		for i, v := range []string{"5", "7"} {
			rec := fmt.Sprintf(`{"seq":"S%d","id":"http-%d","source":"default","specversion":"1.0","type":"it.requests","subject":"http_cust","value":%s,"event_time":"%s","received_at":"%s"}`,
				i, i, v, time.Now().UTC().Format(time.RFC3339), time.Now().UTC().Format(time.RFC3339))
			require.NoError(t, w.Add(portability.KindEvent, json.RawMessage(rec)))
		}
		require.NoError(t, w.Close())
		small := buf.Bytes()

		p3 := newProject()
		code, rep := post(p3, "?dry_run=true", small)
		require.Equal(t, http.StatusOK, code, "%v", rep)
		assert.Equal(t, false, rep["committed"])
		assert.Equal(t, 0, dst.count(t, `SELECT count(*) FROM events WHERE project_id=$1`, p3))

		code, rep = post(p3, "", small)
		require.Equal(t, http.StatusOK, code, "%v", rep)
		assert.Equal(t, true, rep["committed"])
		assert.Equal(t, 2, dst.count(t, `SELECT count(*) FROM events WHERE project_id=$1`, p3))
		assert.Equal(t, 1, dst.count(t, `SELECT count(*) FROM usage_aggregates WHERE project_id=$1 AND agg_value=12`, p3))

		code, _ = post(p3, "", small)
		require.Equal(t, http.StatusOK, code)
		assert.Equal(t, 2, dst.count(t, `SELECT count(*) FROM events WHERE project_id=$1`, p3), "importing twice adds nothing")
		assert.Equal(t, 1, dst.count(t, `SELECT count(*) FROM usage_aggregates WHERE project_id=$1 AND agg_value=12`, p3))

		// The full bundle again into the project that already has it: nothing new.
		code, rep = post(target, "", bundle)
		require.Equal(t, http.StatusOK, code, "%v", rep)
		assert.Equal(t, 5, dst.count(t, `SELECT count(*) FROM events WHERE project_id=$1`, target), "the 4 imported plus the one sent after the move, nothing re-added")

		// The full bundle into ANOTHER project of the same instance: its metric,
		// customer and invoices already exist under `target`, so it must fail
		// loudly and import nothing, not claim they are "already there".
		p4 := newProject()
		code, rep = post(p4, "", bundle)
		assert.Equal(t, http.StatusUnprocessableEntity, code, "%v", rep)
		assert.Contains(t, fmt.Sprint(rep["checks"]), "already exist in another project")
		assert.Equal(t, 0, dst.count(t, `SELECT count(*) FROM events WHERE project_id=$1`, p4), "rolled back")
		assert.Equal(t, 0, dst.count(t, `SELECT count(*) FROM customers WHERE project_id=$1`, p4))

		code, body := post(p3, "", []byte("not a bundle\n"))
		assert.Equal(t, http.StatusBadRequest, code)
		assert.Equal(t, "BAD_BUNDLE", body["error"].(map[string]any)["code"])
		code, _ = post(p3, "", bundle[:len(bundle)/2])
		assert.Equal(t, http.StatusBadRequest, code, "truncated")
		code, _ = post("", "", small)
		assert.Equal(t, http.StatusBadRequest, code, "no project selected")
	})

	t.Run("only the import route takes a big body", func(t *testing.T) {
		big := bytes.Repeat([]byte("x"), 6*1024*1024)
		code, out := dst.call(t, "POST", "/v1/events", target, "application/json", big)
		assert.Equal(t, http.StatusRequestEntityTooLarge, code, string(out))
		code, _ = dst.call(t, "POST", "/v1/events/batch", target, "application/json", big)
		assert.Equal(t, http.StatusRequestEntityTooLarge, code)
	})
}

func jsonMap(b []byte) map[string]any {
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	return m
}

func withProject(ctx context.Context, id string) context.Context {
	return middleware.WithProjectID(ctx, id)
}
