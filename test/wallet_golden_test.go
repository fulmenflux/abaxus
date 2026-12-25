package test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// The golden wallet test pins what the wallet endpoints and a decision answer
// for a scripted sequence of grants, debits, refusals and ledger rows written
// directly in SQL (the way the portability import writes them), so the way a
// balance is computed can change without changing any answer. Ids and times
// are dropped; everything else is compared as recorded.
//
// To record it again after an intended change:
//
//	UPDATE_GOLDEN=1 go test ./test -run TestWalletGolden
const walletGoldenFile = "testdata/wallet_golden.json"

type walletGoldenStep struct {
	Step   string `json:"step"`
	Status int    `json:"status"`
	Body   any    `json:"body"`
}

func TestWalletGolden(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	ctx := context.Background()
	for _, c := range []string{"w_main", "w_new", "w_sql", "w_many", "w_mixed"} {
		code, body := st.json(t, "POST", "/v1/customers", map[string]any{"id": c, "name": c})
		require.Equal(t, 201, code, "%v", body)
	}
	sql := func(q string, args ...any) {
		t.Helper()
		_, err := st.db.Exec(ctx, q, args...)
		require.NoError(t, err, q)
	}

	var got []walletGoldenStep
	do := func(step, method, path string, in any) {
		t.Helper()
		code, body := st.json(t, method, path, in)
		got = append(got, walletGoldenStep{Step: step, Status: code, Body: dropVolatile(body)})
	}

	do("wallet of a customer without entries", "GET", "/v1/wallets/w_main", nil)
	do("wallet of an unknown customer", "GET", "/v1/wallets/w_nobody", nil)
	do("grant to an unknown customer", "POST", "/v1/wallets/w_nobody/grant", map[string]any{"amount": "1"})
	do("first grant", "POST", "/v1/wallets/w_main/grant", map[string]any{"amount": "100", "currency": "EUR", "reference": "r1", "note": "top-up"})
	do("same grant again", "POST", "/v1/wallets/w_main/grant", map[string]any{"amount": "100", "reference": "r1"})
	do("same reference, other amount", "POST", "/v1/wallets/w_main/grant", map[string]any{"amount": "5", "reference": "r1"})
	do("debit", "POST", "/v1/wallets/w_main/debit", map[string]any{"amount": "30.5"})
	do("debit larger than the balance", "POST", "/v1/wallets/w_main/debit", map[string]any{"amount": "80"})
	do("debit of exactly the balance less a micro unit", "POST", "/v1/wallets/w_main/debit", map[string]any{"amount": "69.499999", "reference": "d2"})
	do("micro grant", "POST", "/v1/wallets/w_main/grant", map[string]any{"amount": "0.000001"})
	do("grant in another currency", "POST", "/v1/wallets/w_main/grant", map[string]any{"amount": "1", "currency": "USD"})
	do("zero amount", "POST", "/v1/wallets/w_main/debit", map[string]any{"amount": "0"})
	do("wallet after postings", "GET", "/v1/wallets/w_main", nil)
	do("debit of the last two micro units", "POST", "/v1/wallets/w_main/debit", map[string]any{"amount": "0.000002"})
	do("debit from an empty wallet", "POST", "/v1/wallets/w_main/debit", map[string]any{"amount": "0.000001"})
	do("wallet at zero", "GET", "/v1/wallets/w_main", nil)

	do("debit before any grant", "POST", "/v1/wallets/w_new/debit", map[string]any{"amount": "1"})
	do("grant without a currency", "POST", "/v1/wallets/w_new/grant", map[string]any{"amount": "12345678901234.123456"})
	do("wallet with a large balance", "GET", "/v1/wallets/w_new", nil)

	// Rows written straight into the ledger, as the portability import does.
	sql(`INSERT INTO wallet_ledger (customer_id, kind, amount, currency, reference)
	     VALUES ('w_sql','grant',40,'SEK','imp-1'), ('w_sql','debit',-15.25,'SEK',NULL), ('w_sql','adjustment',0.25,'SEK',NULL)`)
	do("wallet loaded in SQL", "GET", "/v1/wallets/w_sql", nil)
	do("debit after a SQL load", "POST", "/v1/wallets/w_sql/debit", map[string]any{"amount": "25"})
	do("debit beyond a SQL-loaded balance", "POST", "/v1/wallets/w_sql/debit", map[string]any{"amount": "0.01"})
	do("grant in the SQL-loaded currency", "POST", "/v1/wallets/w_sql/grant", map[string]any{"amount": "1", "currency": "SEK"})

	// More entries than the wallet page shows: the balance counts all of them.
	sql(`INSERT INTO wallet_ledger (customer_id, kind, amount, currency)
	     SELECT 'w_many', 'grant', g * 0.5, 'EUR' FROM generate_series(1, 60) g`)
	do("wallet with more entries than a page", "GET", "/v1/wallets/w_many", nil)

	// A ledger that holds two currencies (only possible by writing SQL): the
	// wallet reports the greater one.
	sql(`INSERT INTO wallet_ledger (customer_id, kind, amount, currency)
	     VALUES ('w_mixed','grant',10,'EUR'), ('w_mixed','grant',5,'USD')`)
	do("wallet with two currencies", "GET", "/v1/wallets/w_mixed", nil)
	do("grant to a two-currency wallet", "POST", "/v1/wallets/w_mixed/grant", map[string]any{"amount": "1", "currency": "EUR"})

	for _, c := range []string{"w_main", "w_new", "w_sql", "w_many", "w_mixed", "w_nobody"} {
		do("decision for "+c, "POST", "/v1/decisions/check", map[string]any{"customer_id": c, "metric_key": "api_calls", "quantity": "1"})
	}

	gotJSON, err := json.MarshalIndent(got, "", "  ")
	require.NoError(t, err)
	gotJSON = append(gotJSON, '\n')
	if os.Getenv("UPDATE_GOLDEN") != "" {
		require.NoError(t, os.MkdirAll(filepath.Dir(walletGoldenFile), 0o755))
		require.NoError(t, os.WriteFile(walletGoldenFile, gotJSON, 0o644))
		t.Logf("recorded %s", walletGoldenFile)
		return
	}
	want, err := os.ReadFile(walletGoldenFile)
	require.NoError(t, err, "record the golden file first: UPDATE_GOLDEN=1")
	require.Equal(t, string(want), string(gotJSON))
}

// dropVolatile removes ids and timestamps from a decoded JSON body.
func dropVolatile(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			if k == "id" || k == "created_at" || k == "request_id" {
				continue
			}
			out[k] = dropVolatile(val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			out[i] = dropVolatile(val)
		}
		return out
	}
	return v
}
