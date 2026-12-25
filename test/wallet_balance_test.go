package test

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"testing"

	"github.com/abaxus/abaxus-api/internal/migrations"
	"github.com/stretchr/testify/require"
)

// TestWalletBalanceMatchesLedger checks that the running balance in
// wallet_balances is always what the ledger sums to, whoever writes the
// ledger and however: the API concurrently with direct SQL inserts, updates
// and deletes an operator might make, a truncate, and the one-time backfill
// of a ledger that predates the trigger.
func TestWalletBalanceMatchesLedger(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	ctx := context.Background()
	exec := func(q string, args ...any) {
		t.Helper()
		_, err := st.db.Exec(ctx, q, args...)
		require.NoError(t, err, q)
	}
	// mismatches lists wallets whose running balance differs from the ledger,
	// in either direction (a balance without entries, entries without one).
	mismatches := func() []string {
		t.Helper()
		rows, err := st.db.Query(ctx, `
			WITH l AS (SELECT project_id, customer_id, sum(amount) AS balance, max(currency) AS currency, count(*) AS entries
			             FROM wallet_ledger GROUP BY project_id, customer_id)
			SELECT COALESCE(l.customer_id, b.customer_id) FROM l
			  FULL JOIN wallet_balances b USING (project_id, customer_id)
			 WHERE (l.balance, l.currency, l.entries) IS DISTINCT FROM (b.balance, b.currency, b.entries)`)
		require.NoError(t, err)
		defer rows.Close()
		var out []string
		for rows.Next() {
			var c string
			require.NoError(t, rows.Scan(&c))
			out = append(out, c)
		}
		require.NoError(t, rows.Err())
		return out
	}

	const customers = 4
	for i := 0; i < customers; i++ {
		code, _ := st.json(t, "POST", "/v1/customers", map[string]any{"id": fmt.Sprintf("wb_%d", i), "name": "wb"})
		require.Equal(t, http.StatusCreated, code)
	}

	t.Run("concurrent API postings and SQL inserts", func(t *testing.T) {
		var wg sync.WaitGroup
		for i := 0; i < customers; i++ {
			path := fmt.Sprintf("/v1/wallets/wb_%d", i)
			code, _ := st.json(t, "POST", path+"/grant", map[string]any{"amount": "50"})
			require.Equal(t, http.StatusCreated, code)
			for j := 0; j < 20; j++ {
				wg.Add(2)
				go func() {
					defer wg.Done()
					code, _ := st.json(t, "POST", path+"/debit", map[string]any{"amount": "3.333333"})
					if code != http.StatusCreated && code != http.StatusPaymentRequired {
						t.Errorf("debit: status %d", code)
					}
				}()
				go func(cust string) {
					defer wg.Done()
					if _, err := st.db.Exec(ctx, `INSERT INTO wallet_ledger (customer_id, kind, amount, currency) VALUES ($1, 'adjustment', 0.5, 'EUR')`, cust); err != nil {
						t.Error(err)
					}
				}(fmt.Sprintf("wb_%d", i))
			}
		}
		wg.Wait()
		require.Empty(t, mismatches())
		var negative int
		require.NoError(t, st.db.QueryRow(ctx, `SELECT count(*) FROM wallet_balances WHERE balance < 0`).Scan(&negative))
		require.Zero(t, negative, "debits never take a balance below zero")
	})

	t.Run("updates and deletes recompute the wallet", func(t *testing.T) {
		exec(`UPDATE wallet_ledger SET amount = amount * 2 WHERE customer_id = 'wb_0' AND kind = 'adjustment'`)
		exec(`UPDATE wallet_ledger SET customer_id = 'wb_3' WHERE id = (SELECT min(id) FROM wallet_ledger WHERE customer_id = 'wb_1')`)
		exec(`DELETE FROM wallet_ledger WHERE customer_id = 'wb_2' AND kind = 'debit'`)
		require.Empty(t, mismatches())
		exec(`DELETE FROM wallet_ledger WHERE customer_id = 'wb_2'`)
		require.Empty(t, mismatches())
		code, w := st.json(t, "GET", "/v1/wallets/wb_2", nil)
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, "", w["currency"], "a wallet with no entries left reads as no wallet")
	})

	t.Run("a ledger written before the trigger is backfilled once", func(t *testing.T) {
		exec(`DROP TRIGGER wallet_ledger_added ON wallet_ledger`)
		exec(`INSERT INTO wallet_ledger (customer_id, kind, amount, currency) VALUES ('wb_0', 'grant', 7, 'EUR'), ('wb_new', 'grant', 9, 'NOK')`)
		require.NotEmpty(t, mismatches(), "without the trigger the balances fall behind")
		require.NoError(t, migrations.RunSchema(ctx, st.db))
		require.Empty(t, mismatches())
		require.NoError(t, migrations.RunSchema(ctx, st.db), "running the migration again is harmless")
		require.Empty(t, mismatches())
	})

	t.Run("a truncate empties the balances", func(t *testing.T) {
		exec(`TRUNCATE wallet_ledger`)
		require.Empty(t, mismatches())
		var n int
		require.NoError(t, st.db.QueryRow(ctx, `SELECT count(*) FROM wallet_balances`).Scan(&n))
		require.Zero(t, n)
	})
}
