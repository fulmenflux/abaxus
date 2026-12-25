package pricing

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/aggregation"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/migrations"
	"github.com/abaxus/abaxus-api/internal/pgdb"
	"github.com/abaxus/abaxus-api/internal/projectctx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

// roundTrips counts the statements and batches a pool sends: one batch is one
// round trip however many statements it holds.
type roundTrips struct{ n atomic.Int64 }

func (r *roundTrips) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	r.n.Add(1)
	return ctx
}
func (r *roundTrips) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
func (r *roundTrips) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	r.n.Add(1)
	return ctx
}
func (r *roundTrips) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (r *roundTrips) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData)     {}

func startPostgres(t *testing.T) (*pgxpool.Pool, *roundTrips) {
	t.Helper()
	ctx := context.Background()
	ctr, err := postgres.Run(ctx, "postgres:16-alpine",
		postgres.WithDatabase("abaxus_pricing"), postgres.WithUsername("abaxus"), postgres.WithPassword("abaxus"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").
			WithOccurrence(2).WithStartupTimeout(90*time.Second)),
	)
	if err != nil {
		t.Skipf("needs docker: %v", err)
	}
	t.Cleanup(func() { _ = ctr.Terminate(context.Background()) })
	dsn, err := ctr.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)
	pool, err := pgdb.New(ctx, dsn, pgdb.PoolOptions{MaxConns: 4, MinConns: 1})
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	require.NoError(t, migrations.Run(ctx, pool))

	cfg := pool.Config().Copy()
	rt := &roundTrips{}
	cfg.ConnConfig.Tracer = rt
	traced, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(traced.Close)
	return traced, rt
}

// computeChargeByCharge is the pricing loop as it was before planUsage: two
// queries per usage charge. It is the reference the batched code must match.
func computeChargeByCharge(ctx context.Context, db *pgxpool.Pool, plan domain.PricePlan, sub domain.Subscription,
	overrides map[string]json.RawMessage, start, end time.Time) ([]domain.LineItem, decimal.Decimal, error) {
	var items []domain.LineItem
	total := decimal.Zero
	for _, charge := range plan.Charges {
		if o, ok := overrides[charge.Key]; ok {
			charge.Properties = o
		}
		var usageVal decimal.Decimal
		if charge.Model != "flat_fee" {
			var aggType string
			_ = db.QueryRow(ctx, `SELECT aggregation_type FROM metrics WHERE key = $1 AND ($2 = '' OR project_id = $2)`,
				charge.MetricKey, projectctx.From(ctx)).Scan(&aggType)
			if aggType == "" {
				aggType = string(aggregation.Sum)
			}
			r, err := aggregation.ParseSQL(aggType, db).Aggregate(ctx, aggregation.AggregateParams{
				ProjectID: projectctx.From(ctx), CustomerID: sub.CustomerID, SubscriptionID: sub.ID,
				MetricKey: charge.MetricKey, PeriodStart: start, PeriodEnd: end,
			})
			if err == nil {
				usageVal = r.Value
			}
		}
		li, err := calculateCharge(charge, usageVal)
		if err != nil {
			return nil, decimal.Zero, err
		}
		items = append(items, li)
		total = total.Add(li.Amount)
	}
	return items, total, nil
}

// TestBatchedUsagePricesLikeTheChargeLoop is the golden test of step 13
// (R-06): the same plan, subscription and events priced by the old
// charge-by-charge loop and by Compute give identical line items and total,
// and Compute's round trips no longer grow with the number of charges.
func TestBatchedUsagePricesLikeTheChargeLoop(t *testing.T) {
	db, rt := startPostgres(t)
	ctx := projectctx.With(context.Background(), "proj_a")
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := db.Exec(context.Background(), sql, args...)
		require.NoError(t, err)
	}
	exec(`INSERT INTO projects (id, name, status) VALUES ('proj_a','a','active'), ('proj_b','b','active') ON CONFLICT DO NOTHING`)
	for _, m := range [][2]string{{"m_sum", "sum"}, {"m_cnt", "count"}, {"m_max", "max"}, {"m_min", "min"},
		{"m_last", "last"}, {"m_uniq", "unique_count"}} {
		exec(`INSERT INTO metrics (key, display_name, aggregation_type, project_id) VALUES ($1,$1,$2,'proj_a')`, m[0], m[1])
	}
	// The same key in another project with another type must not leak in.
	exec(`INSERT INTO metrics (key, display_name, aggregation_type, project_id) VALUES ('m_sum','m_sum','max','proj_b')`)

	start := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	end := start.AddDate(0, 1, 0)
	seq := 0
	event := func(project, sub, typ string, value string, at time.Time, props string) {
		seq++
		exec(`INSERT INTO events (seq, id, source, specversion, type, subject, subscription_id, value, event_time, received_at, properties, project_id)
			VALUES ($1, $1, 'src', '1.0', $2, 'cust_1', $3, $4::numeric, $5, $5, $6::jsonb, $7)`,
			fmt.Sprintf("s%04d", seq), typ, sub, value, at, props, project)
	}
	for i, typ := range []string{"m_sum", "m_cnt", "m_max", "m_min", "m_last", "m_uniq", "m_unknown"} {
		for j := range 7 {
			at := start.Add(time.Duration(i*24+j*3+1) * time.Hour)
			event("proj_a", "sub_1", typ, fmt.Sprintf("%d.%d5", (j*7)%11+1, j), at, fmt.Sprintf(`{"user_id":"u%d"}`, j%4))
		}
	}
	event("proj_a", "sub_2", "m_sum", "1000", start.Add(time.Hour), `{}`)     // another subscription
	event("proj_b", "sub_1", "m_sum", "1000", start.Add(time.Hour), `{}`)     // another project
	event("proj_a", "sub_1", "m_sum", "1000", end.Add(time.Hour), `{}`)       // next period
	event("proj_a", "sub_1", "m_last", "0.5", start.Add(500*time.Hour), `{}`) // the latest value

	plan := domain.PricePlan{Charges: []domain.Charge{
		{Key: "base", Model: "flat_fee", Properties: json.RawMessage(`{"amount":"49"}`)},
		{Key: "sum_unit", MetricKey: "m_sum", Model: "per_unit", Properties: json.RawMessage(`{"unit_amount":"0.013"}`)},
		{Key: "sum_tiered", MetricKey: "m_sum", Model: "tiered", Properties: json.RawMessage(`{"tiers":[{"up_to":10,"unit_amount":"1"},{"up_to":null,"unit_amount":"0.5"}]}`)},
		{Key: "cnt", MetricKey: "m_cnt", Model: "volume", Properties: json.RawMessage(`{"tiers":[{"up_to":5,"unit_amount":"2"},{"up_to":null,"unit_amount":"1.5"}]}`)},
		{Key: "max", MetricKey: "m_max", Model: "package", Properties: json.RawMessage(`{"package_size":3,"unit_amount":"10"}`)},
		{Key: "min", MetricKey: "m_min", Model: "per_unit", Properties: json.RawMessage(`{"unit_amount":"7"}`)},
		{Key: "last", MetricKey: "m_last", Model: "per_unit", Properties: json.RawMessage(`{"unit_amount":"3"}`)},
		{Key: "uniq", MetricKey: "m_uniq", Model: "per_unit", Properties: json.RawMessage(`{"unit_amount":"5"}`)},
		{Key: "unknown", MetricKey: "m_unknown", Model: "per_unit", Properties: json.RawMessage(`{"unit_amount":"1"}`)},
		{Key: "none", MetricKey: "m_absent", Model: "per_unit", Properties: json.RawMessage(`{"unit_amount":"1"}`)},
	}}
	def, err := json.Marshal(plan)
	require.NoError(t, err)
	exec(`INSERT INTO price_plans (id, version, currency, definition, project_id) VALUES ('plan_1','v1','EUR',$1,'proj_a')`, def)
	exec(`INSERT INTO subscriptions (id, customer_id, plan_id, plan_version, start_date, overrides, billing_anchor, project_id)
		VALUES ('sub_1','cust_1','plan_1','v1',$1,'{"min":{"unit_amount":"8"}}',1,'proj_a')`, start)

	sub := domain.Subscription{ID: "sub_1", CustomerID: "cust_1"}
	overrides := map[string]json.RawMessage{"min": json.RawMessage(`{"unit_amount":"8"}`)}
	wantItems, wantTotal, err := computeChargeByCharge(ctx, db, plan, sub, overrides, start, end)
	require.NoError(t, err)

	rt.n.Store(0)
	got, err := Compute(ctx, db, domain.CalculateRequest{SubscriptionID: "sub_1",
		PeriodStart: start.Format(time.RFC3339), PeriodEnd: end.Format(time.RFC3339)})
	require.NoError(t, err)
	trips := rt.n.Load()

	want, err := json.Marshal(wantItems)
	require.NoError(t, err)
	have, err := json.Marshal(got.LineItems)
	require.NoError(t, err)
	require.Equal(t, string(want), string(have), "line items identical to the charge-by-charge loop")
	require.Equal(t, wantTotal.String(), got.TotalAmount.String())
	require.False(t, got.TotalAmount.IsZero())

	// Subscription, plan, metric types, the aggregate batch, the stored result:
	// five, against 3 + 2 per usage charge (21 for this plan) before.
	require.EqualValues(t, 5, trips)

	// The forecast reads usage the same way and fails loudly on errors.
	f, err := ForecastSpend(ctx, db, "sub_1", start.Add(15*24*time.Hour))
	require.NoError(t, err)
	require.Len(t, f.Lines, len(plan.Charges))
}

// TestComputeRefusesUnreadUsage: when the usage of a charge cannot be read,
// Compute returns an error and stores nothing. It priced the charge as zero
// and stored that result under the idempotency key before.
func TestComputeRefusesUnreadUsage(t *testing.T) {
	db, _ := startPostgres(t)
	ctx := context.Background()
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := db.Exec(ctx, sql, args...)
		require.NoError(t, err)
	}
	start := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	exec(`INSERT INTO metrics (key, display_name, aggregation_type) VALUES ('m','m','sum')`)
	def := `{"charges":[{"key":"use","metric_key":"m","model":"per_unit","properties":{"unit_amount":"2"}}]}`
	exec(`INSERT INTO price_plans (id, version, definition) VALUES ('p','v1',$1)`, def)
	exec(`INSERT INTO subscriptions (id, customer_id, plan_id, plan_version, start_date, billing_anchor) VALUES ('s','c','p','v1',$1,1)`, start)
	exec(`INSERT INTO events (seq, id, source, specversion, type, subject, subscription_id, value, event_time, received_at)
		VALUES ('q1','e1','src','1.0','m','c','s',5,$1,$1)`, start.Add(time.Hour))

	// A role that can read everything pricing reads except events: only the
	// aggregate fails.
	exec(`CREATE ROLE pricing_no_events LOGIN PASSWORD 'x'`)
	exec(`GRANT USAGE ON SCHEMA public TO pricing_no_events`)
	exec(`GRANT SELECT ON subscriptions, price_plans, metrics, calculations TO pricing_no_events`)
	exec(`GRANT INSERT ON calculations TO pricing_no_events`)
	cfg := db.Config().Copy()
	cfg.ConnConfig.User, cfg.ConnConfig.Password = "pricing_no_events", "x"
	cfg.ConnConfig.Tracer = nil
	limited, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(limited.Close)

	req := domain.CalculateRequest{SubscriptionID: "s", IdempotencyKey: "calc-1",
		PeriodStart: start.Format(time.RFC3339), PeriodEnd: start.AddDate(0, 1, 0).Format(time.RFC3339)}
	_, err = Compute(ctx, limited, req)
	var ue *UsageError
	require.ErrorAs(t, err, &ue)
	require.Equal(t, "m", ue.Metric)
	require.Equal(t, "failed to read usage of m", err.Error(), "no database detail in the message")
	var stored int
	require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM calculations WHERE idempotency_key = 'calc-1'`).Scan(&stored))
	require.Zero(t, stored, "nothing stored under the idempotency key")

	// With access, the same request prices the usage.
	got, err := Compute(ctx, db, req)
	require.NoError(t, err)
	require.Equal(t, "10", got.TotalAmount.String())
}
