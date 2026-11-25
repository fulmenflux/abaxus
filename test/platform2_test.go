package test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/invoices"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// callAs sends a request with an API key instead of the master key.
func (s *ingestStack) callAs(t *testing.T, token, method, path, contentType string, body []byte) (int, []byte) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(string(body)))
	req.Header.Set("Authorization", "Bearer "+token)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := s.app.Test(req, 20000)
	require.NoError(t, err)
	defer resp.Body.Close()
	var buf strings.Builder
	b := make([]byte, 4096)
	for {
		n, err := resp.Body.Read(b)
		buf.Write(b[:n])
		if err != nil {
			break
		}
	}
	return resp.StatusCode, []byte(buf.String())
}

func (s *ingestStack) newProject(t *testing.T) string {
	t.Helper()
	_, p := s.json(t, "POST", "/v1/projects", map[string]any{"name": s.nextID("p")})
	return p["id"].(string)
}

func (s *ingestStack) newKey(t *testing.T, project, keyType string) string {
	t.Helper()
	b, _ := json.Marshal(map[string]any{"name": keyType + "-key", "key_type": keyType})
	code, out := s.call(t, "POST", "/v1/api-keys", project, "application/json", b)
	require.Equal(t, http.StatusCreated, code, string(out))
	return jsonMap(out)["raw_key"].(string)
}

func TestReadOnlyKeysCannotChangeAnything(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	project := st.newProject(t)
	ro := st.newKey(t, project, "read")
	jsonCT := "application/json"

	t.Run("it can look", func(t *testing.T) {
		for _, path := range []string{"/v1/metrics", "/v1/budgets", "/v1/ingest/status", "/v1/manifest", "/v1/invoice-templates", "/v1/export"} {
			code, _ := st.callAs(t, ro, "GET", path, "", nil)
			assert.Equal(t, http.StatusOK, code, path)
		}
	})
	t.Run("it can ask questions that change nothing", func(t *testing.T) {
		code, _ := st.callAs(t, ro, "POST", "/v1/decisions/check", jsonCT, []byte(`{"customer_id":"c","metric_key":"m"}`))
		assert.Equal(t, http.StatusOK, code)
	})
	t.Run("it cannot change anything", func(t *testing.T) {
		for _, c := range []struct{ method, path, body string }{
			{"POST", "/v1/events", `{"id":"x","type":"m","subject":"c","data":{"value":1}}`},
			{"POST", "/v1/events/batch", `{"events":[]}`},
			{"POST", "/v1/metrics", `{"key":"k","display_name":"K","aggregation_type":"sum"}`},
			{"POST", "/v1/budgets", `{"customer_id":"c","metric_key":"m","limit":"1"}`},
			{"POST", "/v1/wallets/c/grant", `{"amount":"1"}`},
			{"POST", "/v1/manifest/apply", `apiVersion: abaxus/v1`},
			{"POST", "/v1/api-keys", `{"name":"n","key_type":"secret"}`},
			{"POST", "/v1/import", `x`},
			{"DELETE", "/v1/budgets/anything", ``},
		} {
			code, out := st.callAs(t, ro, c.method, c.path, jsonCT, []byte(c.body))
			assert.Equal(t, http.StatusForbidden, code, "%s %s", c.method, c.path)
			assert.Contains(t, string(out), "READ_ONLY_KEY")
		}
	})
	t.Run("through MCP it neither sees nor can call tools that change data", func(t *testing.T) {
		rpc := func(method string, params any) map[string]any {
			b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
			code, out := st.callAs(t, ro, "POST", "/v1/mcp", jsonCT, b)
			require.Equal(t, http.StatusOK, code)
			return jsonMap(out)
		}
		names := map[string]bool{}
		for _, x := range rpc("tools/list", nil)["result"].(map[string]any)["tools"].([]any) {
			names[x.(map[string]any)["name"].(string)] = true
		}
		assert.True(t, names["check_decision"])
		assert.True(t, names["export_manifest"])
		assert.False(t, names["ingest_event"])
		assert.False(t, names["apply_manifest"])
		assert.False(t, names["set_budget"])

		res := rpc("tools/call", map[string]any{"name": "ingest_event", "arguments": map[string]any{"id": "1", "metric": "m", "customer_id": "c"}})["result"].(map[string]any)
		assert.Equal(t, true, res["isError"])
		assert.Contains(t, fmt.Sprint(res["content"]), "read-only")
		assert.Equal(t, 0, st.count(t, `SELECT count(*) FROM events WHERE project_id=$1`, project))
	})
	t.Run("a secret key of the same project still can", func(t *testing.T) {
		sec := st.newKey(t, project, "secret")
		code, _ := st.callAs(t, sec, "POST", "/v1/metrics", jsonCT, []byte(`{"key":"ro_metric","display_name":"K","aggregation_type":"sum"}`))
		assert.Equal(t, http.StatusCreated, code)
	})
}

func TestHardCapsRefuseEventsAtIngest(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	cust := st.nextID("cap")
	code, _ := st.json(t, "POST", "/v1/metrics", map[string]any{"key": "cap.units", "display_name": "Units", "aggregation_type": "sum"})
	require.Equal(t, http.StatusCreated, code)
	code, _ = st.json(t, "POST", "/v1/budgets", map[string]any{"customer_id": cust, "metric_key": "cap.units", "limit": "50", "hard_cap": true})
	require.Equal(t, http.StatusOK, code)
	send := func(id string, v int) (int, map[string]any) {
		return st.post(t, "/v1/events", map[string]any{"id": id, "type": "cap.units", "subject": cust, "data": map[string]any{"value": v}})
	}

	code, _ = send("c1", 30)
	assert.Equal(t, http.StatusAccepted, code)
	code, body := send("c2", 30)
	assert.Equal(t, http.StatusTooManyRequests, code, "30 + 30 is past 50")
	assert.Equal(t, "BUDGET_CAP_REACHED", body["error"].(map[string]any)["code"])
	code, _ = send("c3", 20)
	assert.Equal(t, http.StatusAccepted, code, "exactly the limit is allowed")
	code, _ = send("c4", 1)
	assert.Equal(t, http.StatusTooManyRequests, code)
	assert.Equal(t, 2, st.count(t, `SELECT count(*) FROM events WHERE subject=$1`, cust), "refused events are not stored")

	t.Run("the same event sent again is still a duplicate, not a refusal", func(t *testing.T) {
		code, body := send("c1", 30)
		// c1 was accepted before the cap was reached; a retry of it is a duplicate.
		assert.Equal(t, http.StatusAccepted, code)
		assert.Equal(t, true, body["idempotent"])
	})

	t.Run("a batch refuses per event", func(t *testing.T) {
		other := st.nextID("cap-b")
		st.json(t, "POST", "/v1/budgets", map[string]any{"customer_id": other, "metric_key": "cap.units", "limit": "10", "hard_cap": true})
		evs := []map[string]any{}
		for i, v := range []int{6, 6, 4} {
			evs = append(evs, map[string]any{"id": fmt.Sprintf("b%d", i), "type": "cap.units", "subject": other, "data": map[string]any{"value": v}})
		}
		code, out := st.post(t, "/v1/events/batch", map[string]any{"events": evs})
		require.Equal(t, http.StatusMultiStatus, code)
		var statuses []int
		for _, r := range out["results"].([]any) {
			statuses = append(statuses, int(r.(map[string]any)["status"].(float64)))
		}
		assert.Equal(t, []int{202, 429, 202}, statuses, "6 ok, 6 over, 4 fits")
	})

	t.Run("a budget without a hard cap does not refuse", func(t *testing.T) {
		soft := st.nextID("soft")
		st.json(t, "POST", "/v1/budgets", map[string]any{"customer_id": soft, "metric_key": "cap.units", "limit": "5"})
		code, _ := st.post(t, "/v1/events", map[string]any{"id": "s1", "type": "cap.units", "subject": soft, "data": map[string]any{"value": 500}})
		assert.Equal(t, http.StatusAccepted, code)
	})
}

// walletBalance reads a customer's balance through the API.
func walletBalance(t *testing.T, st *ingestStack, cust string) decimal.Decimal {
	t.Helper()
	_, w := st.json(t, "GET", "/v1/wallets/"+cust, nil)
	b, _ := decimal.NewFromString(w["balance"].(string))
	return b
}

func newInvoice(t *testing.T, st *ingestStack, cust, key string, lines ...domain.LineItem) domain.Invoice {
	t.Helper()
	total := decimal.Zero
	for _, l := range lines {
		total = total.Add(l.Amount)
	}
	inv, err := invoices.NewPostgresRepository(st.db).Insert(context.Background(), invoices.InvoiceInsertInput{
		CustomerID: cust, Currency: "EUR", Source: "manual", IdempotencyKey: key, Total: total,
		PeriodStart: time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), PeriodEnd: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC),
		Billings: []domain.InvoiceSubscriptionBilling{{SubscriptionID: "s", Amount: total, LineItems: lines}},
	})
	require.NoError(t, err)
	return inv
}

func line(key string, amount int64) domain.LineItem {
	return domain.LineItem{ChargeKey: key, MetricKey: key, Quantity: decimal.NewFromInt(1), Amount: decimal.NewFromInt(amount)}
}

func TestPrepaidCreditPaysInvoices(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	cust := st.nextID("credit")
	st.json(t, "POST", "/v1/customers", map[string]any{"id": cust, "name": "Credit GmbH",
		"metadata": map[string]string{"street": "Hauptstr. 1", "city": "Berlin", "postal_code": "10115", "country": "DE", "email": "ap@c.de"}})
	st.json(t, "PUT", "/v1/settings/organization/seller", map[string]any{"settings": map[string]any{
		"name": "Seller B.V.", "vat_id": "NL1", "street": "Dam 1", "city": "Amsterdam", "postal_code": "1012", "country": "NL",
		"email": "b@s.nl", "vat_rate": "21"}})
	st.json(t, "POST", "/v1/wallets/"+cust+"/grant", map[string]any{"amount": "100", "currency": "EUR"})

	t.Run("credit covers the invoice: no card, credit goes down, the invoice says so", func(t *testing.T) {
		inv := newInvoice(t, st, cust, "pay-full", line("a", 30), line("b", 50))
		code, out := st.json(t, "POST", "/v1/invoices/"+inv.ID+"/charge", nil)
		require.Equal(t, http.StatusOK, code, "%v", out)
		assert.Equal(t, "prepaid_credit", out["provider"])
		assert.Equal(t, "20", walletBalance(t, st, cust).String())
		_, got := st.json(t, "GET", "/v1/invoices/"+inv.ID, nil)
		assert.Equal(t, "paid", got["status"])
		assert.Equal(t, "80", got["credit_applied"])

		// charging again changes nothing
		code, _ = st.json(t, "POST", "/v1/invoices/"+inv.ID+"/charge", nil)
		assert.NotEqual(t, http.StatusOK, code)
		assert.Equal(t, "20", walletBalance(t, st, cust).String())

		// the e-invoice shows the prepaid amount and what is left to pay
		code2, xml := st.call(t, "GET", "/v1/invoices/"+inv.ID+"/render?template=ubl-peppol-bis3", "", "", nil)
		require.Equal(t, http.StatusOK, code2, string(xml))
		assert.Contains(t, string(xml), `<cbc:PrepaidAmount currencyID="EUR">80.00</cbc:PrepaidAmount>`)
		assert.Contains(t, string(xml), `<cbc:PayableAmount currencyID="EUR">16.80</cbc:PayableAmount>`, "96.80 gross less 80 prepaid")
	})

	t.Run("the card fails after credit was taken: the credit comes back, and a retry works", func(t *testing.T) {
		inv := newInvoice(t, st, cust, "pay-card", line("c", 70))
		before := walletBalance(t, st, cust) // 20: less than the invoice, so a card is needed for the rest
		for attempt := 1; attempt <= 2; attempt++ {
			code, _ := st.json(t, "POST", "/v1/invoices/"+inv.ID+"/charge", nil)
			assert.NotEqual(t, http.StatusOK, code, "no payment method, so the card fails (attempt %d)", attempt)
			assert.Equal(t, before.String(), walletBalance(t, st, cust).String(), "credit returned after attempt %d", attempt)
			_, got := st.json(t, "GET", "/v1/invoices/"+inv.ID, nil)
			assert.Equal(t, "issued", got["status"])
			assert.Equal(t, "0", got["credit_applied"])
		}
		// now enough credit arrives and the same invoice is paid from it
		st.json(t, "POST", "/v1/wallets/"+cust+"/grant", map[string]any{"amount": "100"})
		code, out := st.json(t, "POST", "/v1/invoices/"+inv.ID+"/charge", nil)
		require.Equal(t, http.StatusOK, code, "%v", out)
		assert.Equal(t, "50", walletBalance(t, st, cust).String(), "20 + 100 - 70")
	})

	t.Run("concurrent charges of one invoice take the credit once", func(t *testing.T) {
		c2 := st.nextID("credit-race")
		st.json(t, "POST", "/v1/customers", map[string]any{"id": c2, "name": "Race GmbH"}) // wallets need a customer
		st.json(t, "POST", "/v1/wallets/"+c2+"/grant", map[string]any{"amount": "100", "currency": "EUR"})
		inv := newInvoice(t, st, c2, "pay-race", line("r", 60))
		var ok atomic.Int32
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if code, _ := st.json(t, "POST", "/v1/invoices/"+inv.ID+"/charge", nil); code == http.StatusOK {
					ok.Add(1)
				}
			}()
		}
		wg.Wait()
		assert.Equal(t, "40", walletBalance(t, st, c2).String(), "60 taken once, not eight times")
		assert.GreaterOrEqual(t, ok.Load(), int32(1))
	})
}

func TestCreditNotes(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	cust := st.nextID("cn")
	st.json(t, "POST", "/v1/customers", map[string]any{"id": cust, "name": "Note GmbH",
		"metadata": map[string]string{"street": "Hauptstr. 1", "city": "Berlin", "postal_code": "10115", "country": "DE", "email": "ap@n.de"}})
	st.json(t, "PUT", "/v1/settings/organization/seller", map[string]any{"settings": map[string]any{
		"name": "Seller B.V.", "vat_id": "NL1", "street": "Dam 1", "city": "Amsterdam", "postal_code": "1012", "country": "NL",
		"email": "b@s.nl", "vat_rate": "21"}})

	inv := newInvoice(t, st, cust, "cn-1", line("a", 30), line("b", 50)) // net 80
	path := "/v1/invoices/" + inv.ID + "/credit-notes"

	t.Run("a reason is required", func(t *testing.T) {
		code, _ := st.json(t, "POST", path, map[string]any{"amount": "10"})
		assert.Equal(t, http.StatusBadRequest, code)
	})
	t.Run("a partial credit gets the first credit note number", func(t *testing.T) {
		code, cn := st.json(t, "POST", path, map[string]any{"reason": "Billed twice", "amount": "20"})
		require.Equal(t, http.StatusCreated, code, "%v", cn)
		assert.Equal(t, "CN-000001", cn["number"])
		assert.Equal(t, inv.Number, cn["invoice_number"])
		_, got := st.json(t, "GET", "/v1/invoices/"+inv.ID, nil)
		assert.Equal(t, "issued", got["status"], "the invoice itself is untouched")
		assert.Equal(t, inv.Number, got["number"])
	})
	t.Run("more than what is left is refused", func(t *testing.T) {
		code, out := st.json(t, "POST", path, map[string]any{"reason": "Too much", "amount": "61"})
		assert.Equal(t, http.StatusConflict, code)
		assert.Equal(t, "CREDIT_EXCEEDS_INVOICE", out["error"].(map[string]any)["code"])
	})
	t.Run("crediting the whole invoice after part of it asks for an amount", func(t *testing.T) {
		code, out := st.json(t, "POST", path, map[string]any{"reason": "All"})
		assert.Equal(t, http.StatusConflict, code)
		assert.Equal(t, "INVOICE_NOT_CREDITABLE", out["error"].(map[string]any)["code"])
	})
	t.Run("a credit note renders as a UBL CreditNote and as CII", func(t *testing.T) {
		_, list := st.json(t, "GET", path, nil)
		id := list["data"].([]any)[0].(map[string]any)["id"].(string)
		code, xml := st.call(t, "GET", "/v1/credit-notes/"+id+"/render?template=ubl-peppol-bis3", "", "", nil)
		require.Equal(t, http.StatusOK, code, string(xml))
		assert.Contains(t, string(xml), "<CreditNote ")
		assert.Contains(t, string(xml), "<cbc:CreditNoteTypeCode>381</cbc:CreditNoteTypeCode>")
		assert.Contains(t, string(xml), "<cbc:ID>"+inv.Number+"</cbc:ID>")
		assert.Contains(t, string(xml), `<cbc:PayableAmount currencyID="EUR">24.20</cbc:PayableAmount>`, "20 + 21% VAT")
		code, xml = st.call(t, "GET", "/v1/credit-notes/"+id+"/render?template=cii-en16931", "", "", nil)
		require.Equal(t, http.StatusOK, code, string(xml))
		assert.Contains(t, string(xml), "<ram:TypeCode>381</ram:TypeCode>")
	})
	t.Run("concurrent credits cannot together exceed the invoice", func(t *testing.T) {
		var ok atomic.Int32
		var wg sync.WaitGroup
		for i := 0; i < 5; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if code, _ := st.json(t, "POST", path, map[string]any{"reason": "Race", "amount": "30"}); code == http.StatusCreated {
					ok.Add(1)
				}
			}()
		}
		wg.Wait()
		assert.EqualValues(t, 2, ok.Load(), "60 left: two credits of 30 fit, the other three do not")
		_, got := st.json(t, "GET", "/v1/invoices/"+inv.ID, nil)
		assert.Equal(t, "void", got["status"], "fully credited")
		var nums []string
		rows, err := st.db.Query(context.Background(), `SELECT number FROM credit_notes WHERE invoice_id=$1 ORDER BY number`, inv.ID)
		require.NoError(t, err)
		for rows.Next() {
			var n string
			require.NoError(t, rows.Scan(&n))
			nums = append(nums, n)
		}
		rows.Close()
		assert.Equal(t, []string{"CN-000001", "CN-000002", "CN-000003"}, nums, "no gaps even with losers in the race")
	})
	t.Run("a void invoice cannot be credited again", func(t *testing.T) {
		code, _ := st.json(t, "POST", path, map[string]any{"reason": "Again", "amount": "1"})
		assert.Equal(t, http.StatusConflict, code)
	})
	t.Run("crediting a whole invoice at once", func(t *testing.T) {
		inv2 := newInvoice(t, st, cust, "cn-2", line("x", 40))
		code, cn := st.json(t, "POST", "/v1/invoices/"+inv2.ID+"/credit-notes", map[string]any{"reason": "Cancelled"})
		require.Equal(t, http.StatusCreated, code, "%v", cn)
		assert.Equal(t, "CN-000004", cn["number"])
		assert.Equal(t, "40", cn["net_amount"])
	})
}

func TestSpendForecastAndPerLineVAT(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	cust := st.nextID("spend")
	manifest := `apiVersion: abaxus/v1
metrics:
  - { key: spend_calls, display_name: Calls, aggregation_type: sum }
  - { key: spend_peak, display_name: Peak, aggregation_type: max }
plans:
  - id: spend_plan
    name: Spend
    currency: EUR
    charges:
      - { key: base, metric_key: spend_calls, model: flat_fee, tax_rate: "9", properties: { amount: "10" } }
      - { key: calls, metric_key: spend_calls, model: per_unit, tax_rate: "21", properties: { unit_amount: "0.5" } }
      - { key: peak, metric_key: spend_peak, model: per_unit, properties: { unit_amount: "2" } }
`
	code, out := st.call(t, "POST", "/v1/manifest/apply", "", "application/yaml", []byte(manifest))
	require.Equal(t, http.StatusOK, code, string(out))
	st.json(t, "POST", "/v1/customers", map[string]any{"id": cust, "name": "Spend GmbH",
		"metadata": map[string]string{"street": "Hauptstr. 1", "city": "Berlin", "postal_code": "10115", "country": "DE", "email": "ap@s.de"}})
	st.json(t, "PUT", "/v1/settings/organization/seller", map[string]any{"settings": map[string]any{
		"name": "Seller B.V.", "vat_id": "NL1", "street": "Dam 1", "city": "Amsterdam", "postal_code": "1012", "country": "NL",
		"email": "b@s.nl", "vat_rate": "21"}})
	code, sub := st.json(t, "POST", "/v1/subscriptions", map[string]any{"customer_id": cust, "plan_id": "spend_plan", "start_date": "2026-01-01T00:00:00Z"})
	require.Equal(t, http.StatusCreated, code, "%v", sub)
	subID := sub["id"].(string)

	for i, e := range []struct {
		metric string
		v      int
	}{{"spend_calls", 40}, {"spend_calls", 20}, {"spend_peak", 7}} {
		code, _ := st.post(t, "/v1/events", map[string]any{"id": fmt.Sprintf("sp-%d", i), "type": e.metric, "subject": cust,
			"data": map[string]any{"value": e.v, "subscription_id": subID}})
		require.Equal(t, http.StatusAccepted, code)
	}

	t.Run("projects spend with the plan's own prices", func(t *testing.T) {
		code, f := st.json(t, "GET", "/v1/forecast/spend?subscription_id="+subID, nil)
		require.Equal(t, http.StatusOK, code, "%v", f)
		// to date: 10 flat + 60 * 0.5 + peak 7 * 2 = 54
		assert.Equal(t, "54", f["spend_to_date"])
		proj, _ := decimal.NewFromString(f["projected_spend"].(string))
		assert.True(t, proj.GreaterThanOrEqual(decimal.NewFromInt(54)), "projected %s is at least what is already spent", proj)
		methods := map[string]string{}
		for _, l := range f["lines"].([]any) {
			m := l.(map[string]any)
			methods[m["charge_key"].(string)] = m["method"].(string)
		}
		assert.Equal(t, map[string]string{"base": "none", "calls": "linear", "peak": "hold"}, methods)
		assert.NotEmpty(t, f["notes"])
	})
	t.Run("unknown subscription is a 404", func(t *testing.T) {
		code, _ := st.json(t, "GET", "/v1/forecast/spend?subscription_id=sub_nope", nil)
		assert.Equal(t, http.StatusNotFound, code)
	})

	t.Run("each charge's VAT rate reaches the e-invoice", func(t *testing.T) {
		code, inv := st.json(t, "POST", "/v1/invoices", map[string]any{"customer_id": cust, "subscription_ids": []string{subID},
			"period_start": time.Now().UTC().Format("2006-01") + "-01T00:00:00Z",
			"period_end":   time.Now().UTC().AddDate(0, 1, 0).Format("2006-01") + "-01T00:00:00Z"})
		require.Equal(t, http.StatusCreated, code, "%v", inv)
		code, xml := st.call(t, "GET", "/v1/invoices/"+inv["id"].(string)+"/render?template=ubl-peppol-bis3", "", "", nil)
		require.Equal(t, http.StatusOK, code, string(xml))
		s := string(xml)
		// base is 9%; calls (21%) and peak (no rate, so the seller's 21%) share one group.
		assert.Equal(t, 2, strings.Count(s, "<cac:TaxSubtotal>"))
		assert.Contains(t, s, "<cbc:Percent>9</cbc:Percent>")
		assert.Contains(t, s, "<cbc:Percent>21</cbc:Percent>")
	})
}
