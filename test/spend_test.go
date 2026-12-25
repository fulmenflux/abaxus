package test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domains/budgets"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// call sends any request to the stack as the master key, optionally inside a project.
func (s *ingestStack) call(t *testing.T, method, path, projectID, contentType string, body []byte) (int, []byte) {
	t.Helper()
	req := httptest.NewRequest(method, path, bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testMasterKey)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if projectID != "" {
		req.Header.Set("X-Project-ID", projectID)
	}
	resp, err := s.app.Test(req, 20000)
	require.NoError(t, err)
	defer resp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	return resp.StatusCode, buf.Bytes()
}

func (s *ingestStack) json(t *testing.T, method, path string, in any) (int, map[string]any) {
	t.Helper()
	var b []byte
	if in != nil {
		var err error
		b, err = json.Marshal(in)
		require.NoError(t, err)
	}
	code, out := s.call(t, method, path, "", "application/json", b)
	var m map[string]any
	_ = json.Unmarshal(out, &m)
	return code, m
}

func TestWalletsNeverGoNegative(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	cust := st.nextID("wallet")
	st.json(t, "POST", "/v1/customers", map[string]any{"id": cust, "name": "Wallet GmbH"}) // a wallet needs a customer
	path := "/v1/wallets/" + cust

	code, _ := st.json(t, "POST", path+"/grant", map[string]any{"amount": "100", "currency": "EUR", "reference": "topup-1"})
	require.Equal(t, http.StatusCreated, code)

	t.Run("same reference is not granted twice", func(t *testing.T) {
		code, body := st.json(t, "POST", path+"/grant", map[string]any{"amount": "100", "reference": "topup-1"})
		assert.Equal(t, http.StatusOK, code)
		assert.Equal(t, true, body["idempotent"])
		code, _ = st.json(t, "POST", path+"/grant", map[string]any{"amount": "5", "reference": "topup-1"})
		assert.Equal(t, http.StatusConflict, code, "same reference, different amount")
	})

	t.Run("concurrent debits cannot overspend", func(t *testing.T) {
		var ok, refused atomic.Int32
		var wg sync.WaitGroup
		for i := 0; i < 30; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				code, _ := st.json(t, "POST", path+"/debit", map[string]any{"amount": "10"})
				switch code {
				case http.StatusCreated:
					ok.Add(1)
				case http.StatusPaymentRequired:
					refused.Add(1)
				default:
					t.Errorf("unexpected status %d", code)
				}
			}()
		}
		wg.Wait()
		assert.EqualValues(t, 10, ok.Load(), "100 of credit pays for ten debits of 10")
		assert.EqualValues(t, 20, refused.Load())
		_, w := st.json(t, "GET", path, nil)
		assert.Equal(t, "0", w["balance"])
	})

	t.Run("currency cannot change", func(t *testing.T) {
		code, _ := st.json(t, "POST", path+"/grant", map[string]any{"amount": "1", "currency": "USD"})
		assert.Equal(t, http.StatusConflict, code)
	})
}

func TestBudgetsAlertsForecastAndDecisions(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	const metric = "it.requests" // the metric type used by ev()
	cust := st.nextID("cust")
	st.json(t, "POST", "/v1/customers", map[string]any{"id": cust, "name": "Budget GmbH"}) // the empty-wallet case needs a customer

	code, _ := st.json(t, "POST", "/v1/metrics", map[string]any{"key": metric, "display_name": "Requests", "aggregation_type": "sum"})
	require.Equal(t, http.StatusCreated, code)
	code, body := st.json(t, "POST", "/v1/budgets", map[string]any{
		"customer_id": cust, "metric_key": metric, "limit": "100", "hard_cap": true, "thresholds": []int{50, 80, 100}})
	require.Equal(t, http.StatusOK, code)
	require.NotEmpty(t, body["id"])

	add := func(n int) {
		code, _ := st.post(t, "/v1/events", ev(st.nextID("e"), cust, n))
		require.Equal(t, http.StatusAccepted, code)
	}
	usageIs := func(want string) {
		eventually(t, 10*time.Second, "usage "+want, func() bool {
			var ok bool
			err := st.db.QueryRow(context.Background(),
				`SELECT COALESCE(sum(agg_value),0) = $2::numeric FROM usage_aggregates WHERE customer_id=$1`, cust, want).Scan(&ok)
			return err == nil && ok
		})
	}
	alerts := func() []int {
		rows, err := st.db.Query(context.Background(),
			`SELECT threshold FROM budget_alerts a JOIN budgets b ON b.id=a.budget_id WHERE b.customer_id=$1 ORDER BY threshold`, cust)
		require.NoError(t, err)
		defer rows.Close()
		var out []int
		for rows.Next() {
			var th int
			require.NoError(t, rows.Scan(&th))
			out = append(out, th)
		}
		return out
	}
	svc := budgets.NewService(st.db, nil, zerologNop())

	t.Run("a threshold alerts once", func(t *testing.T) {
		add(60)
		usageIs("60")
		n, err := svc.Evaluate(context.Background())
		require.NoError(t, err)
		assert.Equal(t, 1, n)
		assert.Equal(t, []int{50}, alerts())
		n, err = svc.Evaluate(context.Background())
		require.NoError(t, err)
		assert.Equal(t, 0, n, "already alerted")

		add(25)
		usageIs("85")
		n, err = svc.Evaluate(context.Background())
		require.NoError(t, err)
		assert.Equal(t, 1, n)
		assert.Equal(t, []int{50, 80}, alerts())
	})

	t.Run("a run with nothing new to alert writes nothing", func(t *testing.T) {
		pool, counter := countedPool(t, st.db)
		counted := budgets.NewService(pool, nil, zerologNop())
		n, err := counted.Evaluate(context.Background())
		require.NoError(t, err)
		assert.Equal(t, 0, n)
		// 50 and 80 alerted already; before the change each run re-claimed
		// both with an INSERT that affected no row.
		for _, r := range counter.matching("INSERT INTO budget_alerts") {
			assert.NotZero(t, r.rows, "no-op claim: %s", r.sql)
		}

		// A second customer crosses its first threshold: exactly one claim.
		cust2 := st.nextID("cust")
		code, _ := st.json(t, "POST", "/v1/budgets", map[string]any{
			"customer_id": cust2, "metric_key": metric, "limit": "100", "thresholds": []int{10, 20}})
		require.Equal(t, http.StatusOK, code)
		code, _ = st.post(t, "/v1/events", ev(st.nextID("e"), cust2, 15))
		require.Equal(t, http.StatusAccepted, code)
		eventually(t, 10*time.Second, "usage of the second customer", func() bool {
			var ok bool
			err := st.db.QueryRow(context.Background(),
				`SELECT COALESCE(sum(agg_value),0) = 15 FROM usage_aggregates WHERE customer_id=$1`, cust2).Scan(&ok)
			return err == nil && ok
		})
		counter.reset()
		n, err = counted.Evaluate(context.Background())
		require.NoError(t, err)
		assert.Equal(t, 1, n, "only the 10 percent threshold of the second customer is new")
		claims := counter.matching("INSERT INTO budget_alerts")
		require.Len(t, claims, 1, "one claim, for the new threshold only")
		assert.EqualValues(t, 1, claims[0].rows)

		counter.reset()
		n, err = counted.Evaluate(context.Background())
		require.NoError(t, err)
		assert.Equal(t, 0, n)
		assert.Empty(t, counter.matching("INSERT INTO budget_alerts"), "nothing new, nothing written")
		assert.Len(t, counter.runs, 1, "one statement: the selection")
	})

	t.Run("a forecast is one statement", func(t *testing.T) {
		pool, counter := countedPool(t, st.db)
		f, err := budgets.NewService(pool, nil, zerologNop()).Forecast(context.Background(), cust, metric)
		require.NoError(t, err)
		require.NotNil(t, f.Limit, "the budget's limit is part of the forecast")
		assert.Equal(t, "100", f.Limit.String())
		assert.Equal(t, "85", f.UsageToDate.String())
		assert.Len(t, counter.runs, 1, "metric type, usage and limit in one statement (three before)")
	})

	t.Run("budget status reports usage and state", func(t *testing.T) {
		_, out := st.json(t, "GET", "/v1/budgets?customer_id="+cust, nil)
		row := out["data"].([]any)[0].(map[string]any)
		assert.Equal(t, "85", row["usage"])
		assert.Equal(t, "warning", row["state"])
		assert.InDelta(t, 85, row["percent"], 0.001)
	})

	t.Run("forecast extends the pace", func(t *testing.T) {
		code, f := st.json(t, "GET", "/v1/budgets/forecast?customer_id="+cust+"&metric_key="+metric, nil)
		require.Equal(t, http.StatusOK, code)
		assert.Equal(t, "linear", f["method"])
		assert.Equal(t, "85", f["usage_to_date"])
		projected, _ := f["projected"].(string)
		assert.NotEmpty(t, projected)
		assert.NotNil(t, f["projected_percent"], "a budget exists, so the projection is compared with it")
	})

	t.Run("a max metric holds its value instead of growing it", func(t *testing.T) {
		code, _ := st.json(t, "POST", "/v1/metrics", map[string]any{"key": "peak_conns", "display_name": "Peak", "aggregation_type": "max"})
		require.Equal(t, http.StatusCreated, code)
		code, f := st.json(t, "GET", "/v1/budgets/forecast?customer_id="+cust+"&metric_key=peak_conns", nil)
		require.Equal(t, http.StatusOK, code)
		assert.Equal(t, "hold", f["method"])
		assert.Equal(t, f["usage_to_date"], f["projected"])
	})

	decide := func(qty string) map[string]any {
		code, d := st.json(t, "POST", "/v1/decisions/check", map[string]any{"customer_id": cust, "metric_key": metric, "quantity": qty})
		require.Equal(t, http.StatusOK, code)
		return d
	}

	t.Run("hard cap denies what would exceed it", func(t *testing.T) {
		assert.Equal(t, true, decide("10")["allow"], "85 + 10 stays under 100")
		d := decide("20")
		assert.Equal(t, false, d["allow"])
		assert.Equal(t, "budget_cap", d["reasons"].([]any)[0].(map[string]any)["code"])
		assert.Equal(t, "15", d["budget_remaining"])
	})

	t.Run("an empty wallet denies", func(t *testing.T) {
		path := "/v1/wallets/" + cust
		st.json(t, "POST", path+"/grant", map[string]any{"amount": "5"})
		assert.Equal(t, true, decide("1")["allow"])
		st.json(t, "POST", path+"/debit", map[string]any{"amount": "5"})
		d := decide("1")
		assert.Equal(t, false, d["allow"])
		assert.Equal(t, "wallet_empty", d["reasons"].([]any)[0].(map[string]any)["code"])
	})

	t.Run("deleting a budget removes it", func(t *testing.T) {
		code, _ := st.json(t, "DELETE", "/v1/budgets/"+body["id"].(string), nil)
		assert.Equal(t, http.StatusNoContent, code)
		_, out := st.json(t, "GET", "/v1/budgets?customer_id="+cust, nil)
		assert.Empty(t, out["data"])
	})
}

func TestProjectsDoNotShareAggregates(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	cust := st.nextID("shared-customer")

	var projects [2]string
	for i := range projects {
		code, p := st.json(t, "POST", "/v1/projects", map[string]any{"name": st.nextID("proj")})
		require.Equal(t, http.StatusCreated, code)
		projects[i] = p["id"].(string)
	}
	for i, pid := range projects {
		b, _ := json.Marshal(ev("same-event-id", cust, 10*(i+1)))
		code, _ := st.call(t, "POST", "/v1/events", pid, "application/json", b)
		require.Equal(t, http.StatusAccepted, code, "the same event id is a different event in another project")
	}
	for i, pid := range projects {
		want := []string{"10", "20"}[i]
		eventually(t, 10*time.Second, "aggregate for "+pid, func() bool {
			var ok bool
			err := st.db.QueryRow(context.Background(),
				`SELECT agg_value = $3::numeric FROM usage_aggregates WHERE project_id=$1 AND customer_id=$2`, pid, cust, want).Scan(&ok)
			return err == nil && ok
		})
	}
	assert.Equal(t, 2, st.count(t, `SELECT count(*) FROM usage_aggregates WHERE customer_id=$1`, cust))
}

func TestAPIKeysNeedAProject(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	code, _ := st.json(t, "POST", "/v1/api-keys", map[string]any{"name": "k", "key_type": "secret"})
	assert.Equal(t, http.StatusBadRequest, code, "no project selected is a clear 400, not a 500")

	_, p := st.json(t, "POST", "/v1/projects", map[string]any{"name": st.nextID("keys-proj")})
	b, _ := json.Marshal(map[string]any{"name": "k", "key_type": "secret"})
	status, out := st.call(t, "POST", "/v1/api-keys", p["id"].(string), "application/json", b)
	assert.Equal(t, http.StatusCreated, status, string(out))
}

func TestManifestOverHTTP(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	const doc = `apiVersion: abaxus/v1
metrics:
  - key: manifest_tokens
    display_name: Tokens
    aggregation_type: sum
plans:
  - id: manifest_plan
    name: Metered
    charges:
      - { key: tokens, metric_key: manifest_tokens, model: per_unit, properties: { unit_amount: "0.001" } }
`
	apply := func(query, body string) (int, map[string]any) {
		code, out := st.call(t, "POST", "/v1/manifest/apply"+query, "", "application/yaml", []byte(body))
		var m map[string]any
		_ = json.Unmarshal(out, &m)
		return code, m
	}

	code, rep := apply("?dry_run=true", doc)
	require.Equal(t, http.StatusOK, code)
	assert.Equal(t, false, rep["applied"])
	assert.Equal(t, 0, st.count(t, `SELECT count(*) FROM metrics WHERE key='manifest_tokens'`), "dry run changes nothing")

	code, rep = apply("", doc)
	require.Equal(t, http.StatusOK, code)
	assert.Equal(t, true, rep["applied"])
	assert.Equal(t, 1, st.count(t, `SELECT count(*) FROM metrics WHERE key='manifest_tokens'`))
	assert.Equal(t, 1, st.count(t, `SELECT count(*) FROM price_plans WHERE id='manifest_plan'`))

	code, rep = apply("", doc)
	require.Equal(t, http.StatusOK, code)
	for _, r := range rep["results"].([]any) {
		assert.Equal(t, "unchanged", r.(map[string]any)["action"])
	}
	assert.Equal(t, 1, st.count(t, `SELECT count(*) FROM price_plans WHERE id='manifest_plan'`), "no second version")

	code, rep = apply("", `apiVersion: abaxus/v1
metrics:
  - { key: manifest_tokens, display_name: Tokens, aggregation_type: max }
`)
	assert.Equal(t, http.StatusUnprocessableEntity, code)
	assert.Equal(t, false, rep["applied"])

	status, out := st.call(t, "GET", "/v1/manifest", "", "", nil)
	require.Equal(t, http.StatusOK, status)
	assert.Contains(t, string(out), "manifest_tokens")
	assert.Contains(t, string(out), "apiVersion: abaxus/v1")
}

func zerologNop() zerolog.Logger { return zerolog.Nop() }
