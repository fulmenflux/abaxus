package test

import (
	"context"
	"encoding/xml"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/invoices"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInvoiceNumbersAreGaplessAndRendered(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	ctx := context.Background()
	repo := invoices.NewPostgresRepository(st.db)

	_, _ = st.json(t, "POST", "/v1/customers", map[string]any{"id": "cust_inv", "name": "Acme GmbH",
		"metadata": map[string]string{"street": "Hauptstr. 1", "city": "Berlin", "postal_code": "10115", "country": "DE",
			"email": "ap@acme.de", "vat_id": "DE123456789"}})

	insert := func(key string) domain.Invoice {
		inv, err := repo.Insert(ctx, invoices.InvoiceInsertInput{
			CustomerID: "cust_inv", Currency: "EUR", Source: "manual", IdempotencyKey: key, Total: decimal.NewFromInt(80),
			PeriodStart: time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), PeriodEnd: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC),
			Billings: []domain.InvoiceSubscriptionBilling{{SubscriptionID: "s1", Amount: decimal.NewFromInt(80),
				LineItems: []domain.LineItem{{ChargeKey: "tokens", MetricKey: "llm", Quantity: decimal.NewFromInt(1000), Amount: decimal.NewFromInt(80)}}}},
		})
		require.NoError(t, err)
		return inv
	}

	t.Run("concurrent issuing hands out 1..n with no gap", func(t *testing.T) {
		const n = 40
		numbers := make([]string, n)
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				numbers[i] = insert(fmt.Sprintf("gapless-%d", i)).Number
			}()
		}
		wg.Wait()
		sort.Strings(numbers)
		for i, got := range numbers {
			assert.Equal(t, invoices.FormatInvoiceNumber(int64(i+1)), got)
		}
	})

	t.Run("a repeated idempotency key uses no number", func(t *testing.T) {
		first := insert("same-key")
		again := insert("same-key")
		assert.NotEmpty(t, first.Number)
		assert.Empty(t, again.Number, "nothing was issued the second time")
		next := insert("after-dup")
		assert.Equal(t, invoices.FormatInvoiceNumber(42), next.Number, "41 was used by same-key, the repeat burned nothing")
	})

	inv := insert("render-me")

	t.Run("an incomplete invoice says exactly what is missing", func(t *testing.T) {
		code, out := st.call(t, "GET", "/v1/invoices/"+inv.ID+"/render?template=ubl-peppol-bis3", "", "", nil)
		assert.Equal(t, http.StatusUnprocessableEntity, code)
		assert.Contains(t, string(out), "seller.vat_id")
		assert.Contains(t, string(out), "INVOICE_INCOMPLETE")
	})

	code, _ := st.json(t, "PUT", "/v1/settings/organization/seller", map[string]any{"settings": map[string]any{
		"name": "Tom & Jerry B.V.", "vat_id": "NL001234567B01", "street": "Dam 1", "city": "Amsterdam", "postal_code": "1012 JS",
		"country": "NL", "email": "billing@tj.example", "iban": "NL91ABNA0417164300", "vat_rate": "21", "payment_terms_days": 14}})
	require.Equal(t, http.StatusOK, code)

	t.Run("a complete invoice renders as Peppol UBL", func(t *testing.T) {
		code, out := st.call(t, "GET", "/v1/invoices/"+inv.ID+"/render?template=ubl-peppol-bis3", "", "", nil)
		require.Equal(t, http.StatusOK, code, string(out))
		var doc struct {
			ID string `xml:"ID"`
		}
		require.NoError(t, xml.Unmarshal(out, &doc))
		assert.Equal(t, inv.Number, doc.ID)
		assert.Contains(t, string(out), `<cbc:PayableAmount currencyID="EUR">96.80</cbc:PayableAmount>`)
		assert.Contains(t, string(out), "Tom &amp; Jerry B.V.")
	})

	t.Run("XRechnung asks for more, the printable copy for less", func(t *testing.T) {
		code, out := st.call(t, "GET", "/v1/invoices/"+inv.ID+"/render?template=xrechnung-ubl", "", "", nil)
		assert.Equal(t, http.StatusUnprocessableEntity, code)
		assert.Contains(t, string(out), "buyer_reference")
		code, out = st.call(t, "GET", "/v1/invoices/"+inv.ID+"/render", "", "", nil)
		assert.Equal(t, http.StatusOK, code)
		assert.Contains(t, string(out), "Invoice "+inv.Number)
	})

	t.Run("unknown template and unknown invoice", func(t *testing.T) {
		code, _ := st.call(t, "GET", "/v1/invoices/"+inv.ID+"/render?template=nope", "", "", nil)
		assert.Equal(t, http.StatusBadRequest, code)
		code, _ = st.call(t, "GET", "/v1/invoices/inv_missing/render", "", "", nil)
		assert.Equal(t, http.StatusNotFound, code)
	})

	t.Run("templates are listed", func(t *testing.T) {
		_, out := st.json(t, "GET", "/v1/invoice-templates", nil)
		assert.Contains(t, fmt.Sprint(out), "ubl-peppol-bis3")
		assert.Contains(t, fmt.Sprint(out), "facturx")
	})
}
