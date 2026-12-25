package decisions

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domains/budgets"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

type slowBudgets struct {
	st    *budgets.Status
	err   error
	delay time.Duration
}

func (b slowBudgets) For(context.Context, string, string) (*budgets.Status, error) {
	time.Sleep(b.delay)
	return b.st, b.err
}

type slowWallets struct {
	bal    decimal.Decimal
	exists bool
	err    error
	delay  time.Duration
}

func (w slowWallets) Balance(context.Context, string) (decimal.Decimal, string, bool, error) {
	time.Sleep(w.delay)
	return w.bal, "EUR", w.exists, w.err
}

func TestDecideReadsBudgetAndWalletConcurrently(t *testing.T) {
	const delay = 100 * time.Millisecond
	b := slowBudgets{st: &budgets.Status{Budget: budgets.Budget{Limit: decimal.NewFromInt(100), HardCap: true}, Usage: decimal.NewFromInt(95)}, delay: delay}
	w := slowWallets{bal: decimal.Zero, exists: true, delay: delay}

	t0 := time.Now()
	d, err := Decide(context.Background(), b, w, "c", "m", decimal.NewFromInt(10))
	took := time.Since(t0)
	require.NoError(t, err)
	require.Less(t, took, 2*delay-20*time.Millisecond, "one wait, not two")

	require.False(t, d.Allow)
	require.Len(t, d.Reasons, 2)
	require.Equal(t, ReasonBudgetCap, d.Reasons[0].Code)
	require.Equal(t, ReasonWalletEmpty, d.Reasons[1].Code)
	require.Equal(t, "5", *d.Remaining)
	require.Equal(t, "0", *d.Balance)
}

func TestDecideErrors(t *testing.T) {
	budgetErr, walletErr := errors.New("budget down"), errors.New("wallet down")
	st := &budgets.Status{Budget: budgets.Budget{Limit: decimal.NewFromInt(100), HardCap: true}, Usage: decimal.NewFromInt(1)}

	_, err := Decide(context.Background(), slowBudgets{err: budgetErr}, slowWallets{err: walletErr}, "c", "m", decimal.NewFromInt(1))
	require.ErrorIs(t, err, budgetErr, "the budget error is reported first, as before")

	d, err := Decide(context.Background(), slowBudgets{st: st}, slowWallets{err: walletErr}, "c", "m", decimal.NewFromInt(1))
	require.ErrorIs(t, err, walletErr)
	require.Equal(t, "99", *d.Remaining, "the budget part is filled before the wallet error, as before")

	d, err = Decide(context.Background(), slowBudgets{}, slowWallets{}, "c", "m", decimal.NewFromInt(1))
	require.NoError(t, err)
	require.True(t, d.Allow, "no budget and no wallet allows")
}
