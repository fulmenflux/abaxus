package test

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domains/budgets"
	"github.com/stretchr/testify/require"
)

// TestBudgetEvaluateScale times budget evaluation when many budgets are past
// thresholds that already alerted, the steady state of a month. It is a
// measurement, not a check, and runs only when BUDGET_SCALE is set:
//
//	BUDGET_SCALE=10000 go test ./test -run TestBudgetEvaluateScale -v
func TestBudgetEvaluateScale(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("BUDGET_SCALE"))
	if n <= 0 {
		t.Skip("set BUDGET_SCALE to time budget evaluation at that many budgets")
	}
	st := startIngestStacks(t)["direct"]
	ctx := context.Background()
	start := time.Date(time.Now().UTC().Year(), time.Now().UTC().Month(), 1, 0, 0, 0, 0, time.UTC)
	prefix := st.nextID("scale")
	// n customers at 85 % of a 100 limit with thresholds 50, 80, 100: two
	// thresholds crossed and already alerted, one not reached.
	_, err := st.db.Exec(ctx, `
		INSERT INTO budgets (id, project_id, customer_id, metric_key, limit_value, thresholds)
		SELECT $1 || g, 'proj_default', $1 || g, 'scale.metric', 100, '{50,80,100}'
		  FROM generate_series(1, $2) g`, prefix, n)
	require.NoError(t, err)
	_, err = st.db.Exec(ctx, `
		INSERT INTO usage_aggregates (project_id, customer_id, metric_key, period_start, period_end, agg_value, event_count)
		SELECT 'proj_default', $1 || g, 'scale.metric', $3::timestamptz, $3::timestamptz + interval '1 month', 85, 1
		  FROM generate_series(1, $2) g`, prefix, n, start)
	require.NoError(t, err)
	_, err = st.db.Exec(ctx, `
		INSERT INTO budget_alerts (budget_id, period_start, threshold, usage_value)
		SELECT $1 || g, $3, th, 85 FROM generate_series(1, $2) g, unnest('{50,80}'::int[]) th`, prefix, n, start)
	require.NoError(t, err)
	_, err = st.db.Exec(ctx, `ANALYZE budgets; ANALYZE usage_aggregates; ANALYZE budget_alerts`)
	require.NoError(t, err)

	pool, counter := countedPool(t, st.db)
	svc := budgets.NewService(pool, nil, zerologNop())
	_, err = svc.Evaluate(ctx) // warm the cache
	require.NoError(t, err)
	for range 5 {
		counter.reset()
		t0 := time.Now()
		fired, err := svc.Evaluate(ctx)
		require.NoError(t, err)
		t.Logf("budgets=%d fired=%d statements=%d took=%s", n, fired, len(counter.runs), time.Since(t0).Round(time.Millisecond))
	}
}
