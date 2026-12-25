package test

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestWalletScale measures a wallet read (a decision check) and a debit for a
// customer whose ledger already holds WALLET_SCALE entries. It is a
// measurement, not a check:
//
//	WALLET_SCALE=100000 go test ./test -run TestWalletScale -v
func TestWalletScale(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("WALLET_SCALE"))
	if n <= 0 {
		t.Skip("set WALLET_SCALE to measure a wallet with that many ledger entries")
	}
	st := startIngestStacks(t)["direct"]
	ctx := context.Background()
	code, _ := st.json(t, "POST", "/v1/customers", map[string]any{"id": "w_big", "name": "big"})
	require.Equal(t, http.StatusCreated, code)
	// Half grants of 2, half debits of 1: the balance is n/2.
	_, err := st.db.Exec(ctx, `
		INSERT INTO wallet_ledger (customer_id, kind, amount, currency)
		SELECT 'w_big', CASE WHEN g % 2 = 0 THEN 'grant' ELSE 'debit' END,
		       CASE WHEN g % 2 = 0 THEN 2 ELSE -1 END, 'EUR'
		  FROM generate_series(1, $1) g`, n)
	require.NoError(t, err)
	_, err = st.db.Exec(ctx, `VACUUM ANALYZE wallet_ledger`)
	require.NoError(t, err)

	measure := func(name string, runs int, call func() int, want int) {
		t.Helper()
		took := make([]time.Duration, runs)
		for i := range took {
			t0 := time.Now()
			require.Equal(t, want, call(), name)
			took[i] = time.Since(t0)
		}
		sort.Slice(took, func(a, b int) bool { return took[a] < took[b] })
		t.Logf("%s: entries=%d runs=%d p50=%s p95=%s", name, n, runs,
			took[runs/2].Round(10*time.Microsecond), took[runs*95/100].Round(10*time.Microsecond))
	}
	measure("decision", 200, func() int {
		code, _ := st.json(t, "POST", "/v1/decisions/check", map[string]any{"customer_id": "w_big", "metric_key": "api_calls", "quantity": "1"})
		return code
	}, http.StatusOK)
	measure("debit", 100, func() int {
		code, _ := st.json(t, "POST", "/v1/wallets/w_big/debit", map[string]any{"amount": "0.01"})
		return code
	}, http.StatusCreated)

	// Loads of 20,000 rows into one wallet in one transaction, one row per
	// statement and 2,000 rows per statement (how the portability import
	// writes a ledger), timed with the balance triggers and without them (the
	// cost before them).
	load := func(cust string, perStatement int) time.Duration {
		rows := 20000
		tx, err := st.db.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		t0 := time.Now()
		for i := 0; i < rows; i += perStatement {
			_, err := tx.Exec(ctx, `INSERT INTO wallet_ledger (customer_id, kind, amount, currency)
				SELECT $1, 'grant', 1, 'EUR' FROM generate_series(1, $2)`, cust, perStatement)
			require.NoError(t, err)
		}
		require.NoError(t, tx.Commit(ctx))
		return time.Since(t0)
	}
	for _, per := range []int{1, 2000} {
		with := load(fmt.Sprintf("w_load_%d_a", per), per)
		_, err = st.db.Exec(ctx, `ALTER TABLE wallet_ledger DISABLE TRIGGER USER`)
		require.NoError(t, err)
		without := load(fmt.Sprintf("w_load_%d_b", per), per)
		_, err = st.db.Exec(ctx, `ALTER TABLE wallet_ledger ENABLE TRIGGER USER`)
		require.NoError(t, err)
		t.Logf("load of 20000 rows in one transaction, %d per statement: with_triggers=%s without=%s",
			per, with.Round(time.Millisecond), without.Round(time.Millisecond))
	}

	var plan string
	rows, err := st.db.Query(ctx, `EXPLAIN (ANALYZE, BUFFERS) `+walletBalanceQueryForExplain, "proj_default", "w_big")
	require.NoError(t, err)
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		plan += line + "\n"
	}
	require.NoError(t, rows.Err())
	t.Logf("balance plan:\n%s", plan)
}

// walletBalanceQueryForExplain is the statement a balance read runs. Before
// the running balance it was a sum over the customer's ledger:
//
//	SELECT COALESCE(sum(amount), 0), COALESCE(max(currency), ''), count(*) > 0
//	  FROM wallet_ledger WHERE project_id = $1 AND customer_id = $2
const walletBalanceQueryForExplain = `SELECT balance, currency FROM wallet_balances WHERE project_id = $1 AND customer_id = $2`
