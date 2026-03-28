package test

// TestEntitlements_BooleanLimitCustomMerge covers the full entitlements lifecycle:
// plan creation with entitlements → subscriptions → large-volume event ingestion →
// boolean/limit/custom merge rules → exceeded detection → /check endpoint.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func (s *E2ESuite) TestEntitlements_BooleanLimitCustomMerge() {
	t := s.T()
	now := time.Now().UTC()
	periodStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)

	// eventTS returns a timestamp that lands within the current billing month,
	// cycling across day 1–27 so no single batch floods a single second.
	eventTS := func(b int) string {
		return periodStart.AddDate(0, 0, b%27).Format(time.RFC3339)
	}

	// ── 1. Billable metric ────────────────────────────────────────────────────

	type metricResp struct {
		Key string `json:"key"`
	}
	var metricAPI metricResp
	s.post("/v1/metrics", map[string]any{
		"key":              "api_calls",
		"display_name":     "API Calls",
		"aggregation_type": "sum",
		"value_type":       "integer",
	}, &metricAPI)
	require.Equal(t, "api_calls", metricAPI.Key)

	// ── 2. Price plans with entitlements ─────────────────────────────────────
	//
	// Plan BASE – used alone or as foundation:
	//   sso (boolean true)
	//   api_calls_limit (limit 5 000, metric=api_calls)
	//   rate_config (custom JSON)
	//
	// Plan ADDON – stacks on top of BASE:
	//   api_calls_limit (limit 10 000, metric=api_calls) → SUM with BASE = 15 000
	//   analytics (boolean true)
	//   sso (boolean false) → OR with BASE's true = still true

	type planResp struct {
		ID      string `json:"id"`
		Version string `json:"version"`
	}

	var planBase planResp
	s.post("/v1/price-plans", map[string]any{
		"id":       "plan_ent_base",
		"name":     "Base Entitlements Plan",
		"currency": "USD",
		"charges": []map[string]any{{
			"key":        "api_charge",
			"metric_key": "api_calls",
			"model":      "per_unit",
			"properties": map[string]any{"unit_amount": "0.001"},
		}},
		"entitlements": []map[string]any{
			{
				"feature_key":  "sso",
				"display_name": "Single Sign-On",
				"type":         "boolean",
				"value":        true,
			},
			{
				"feature_key":  "api_calls_limit",
				"display_name": "API Call Limit",
				"type":         "limit",
				"value":        5000,
				"metric_key":   "api_calls",
			},
			{
				"feature_key":  "rate_config",
				"display_name": "Rate Config",
				"type":         "custom",
				"value":        map[string]any{"rpm": 100, "burst": 200},
			},
		},
	}, &planBase)
	require.NotEmpty(t, planBase.ID, "BASE plan ID must be set")

	var planAddon planResp
	s.post("/v1/price-plans", map[string]any{
		"id":       "plan_ent_addon",
		"name":     "API Add-on Plan",
		"currency": "USD",
		"charges": []map[string]any{{
			"key":        "addon_fee",
			"metric_key": "api_calls",
			"model":      "flat_fee",
			"properties": map[string]any{"amount": "0.00"},
		}},
		"entitlements": []map[string]any{
			{
				"feature_key":  "api_calls_limit",
				"display_name": "API Call Limit",
				"type":         "limit",
				"value":        10000,
				"metric_key":   "api_calls",
			},
			{
				"feature_key":  "analytics",
				"display_name": "Advanced Analytics",
				"type":         "boolean",
				"value":        true,
			},
			{
				// SSO false on ADDON; after OR merge with BASE's true, must remain true.
				"feature_key":  "sso",
				"display_name": "Single Sign-On",
				"type":         "boolean",
				"value":        false,
			},
		},
	}, &planAddon)
	require.NotEmpty(t, planAddon.ID, "ADDON plan ID must be set")

	// ── 3. Customers ──────────────────────────────────────────────────────────

	type customerResp struct {
		ID string `json:"id"`
	}

	creds := func(tag string) map[string]any {
		return map[string]any{
			"provider": "stripe",
			"credentials": map[string]any{
				"env":             "test",
				"publishable_key": "pk_test_ent_" + tag,
				"secret_key":      "sk_test_ent_" + tag,
			},
		}
	}

	var custSingle customerResp // subscribed to BASE only
	s.post("/v1/customers", map[string]any{"name": "Single Plan Customer", "billing": creds("single")}, &custSingle)
	require.NotEmpty(t, custSingle.ID)

	var custDual customerResp // subscribed to BASE + ADDON
	s.post("/v1/customers", map[string]any{"name": "Dual Plan Customer", "billing": creds("dual")}, &custDual)
	require.NotEmpty(t, custDual.ID)

	var custNone customerResp // no subscriptions at all
	s.post("/v1/customers", map[string]any{"name": "No-Sub Customer", "billing": creds("none")}, &custNone)
	require.NotEmpty(t, custNone.ID)

	// ── 4. Subscriptions ─────────────────────────────────────────────────────

	type subResp struct {
		ID string `json:"id"`
	}
	startDate := periodStart.Format(time.RFC3339)

	var subSingle subResp
	s.post("/v1/subscriptions", map[string]any{
		"customer_id": custSingle.ID,
		"plan_id":     planBase.ID,
		"start_date":  startDate,
	}, &subSingle)
	require.NotEmpty(t, subSingle.ID)

	// Dual customer has two subscriptions: one to each plan.
	var subDualBase subResp
	s.post("/v1/subscriptions", map[string]any{
		"customer_id": custDual.ID,
		"plan_id":     planBase.ID,
		"start_date":  startDate,
	}, &subDualBase)
	require.NotEmpty(t, subDualBase.ID)

	var subDualAddon subResp
	s.post("/v1/subscriptions", map[string]any{
		"customer_id": custDual.ID,
		"plan_id":     planAddon.ID,
		"start_date":  startDate,
	}, &subDualAddon)
	require.NotEmpty(t, subDualAddon.ID)

	// ── 5. Ingest events ─────────────────────────────────────────────────────
	//
	// custSingle: 3 500 api_calls events (value=1 each) → usage = 3 500
	//             Below the BASE limit of 5 000 → not exceeded.
	//
	// custDual:  12 500 api_calls events split evenly between the two subs
	//             → usage = 12 500 (per customer, aggregated by metric + month).
	//             Below the combined limit of 15 000 → not exceeded.

	sendBatch := func(events []map[string]any) {
		var resp map[string]any
		s.postMulti("/v1/events/batch", map[string]any{"events": events}, &resp)
	}

	// custSingle – 35 batches × 100 events = 3 500
	for b := 0; b < 35; b++ {
		batch := make([]map[string]any, 100)
		for i := range batch {
			batch[i] = map[string]any{
				"customer_id":     custSingle.ID,
				"subscription_id": subSingle.ID,
				"metric_key":      "api_calls",
				"value":           "1",
				"timestamp":       eventTS(b),
				"idempotency_key": fmt.Sprintf("ent-single-b%d-e%d", b, i),
			}
		}
		sendBatch(batch)
	}

	// custDual – 125 batches × 100 events = 12 500
	// Alternating between the two subscriptions to exercise cross-sub aggregation.
	for b := 0; b < 125; b++ {
		batch := make([]map[string]any, 100)
		for i := range batch {
			subID := subDualBase.ID
			if i%2 == 0 {
				subID = subDualAddon.ID
			}
			batch[i] = map[string]any{
				"customer_id":     custDual.ID,
				"subscription_id": subID,
				"metric_key":      "api_calls",
				"value":           "1",
				"timestamp":       eventTS(b),
				"idempotency_key": fmt.Sprintf("ent-dual-b%d-e%d", b, i),
			}
		}
		sendBatch(batch)
	}

	s.waitForEvents(custSingle.ID, 3500)
	s.waitForEvents(custDual.ID, 12500)

	// ── 6. Response types ─────────────────────────────────────────────────────

	type resolvedEnt struct {
		FeatureKey   string          `json:"feature_key"`
		DisplayName  string          `json:"display_name"`
		Type         string          `json:"type"`
		Granted      bool            `json:"granted"`
		Value        json.RawMessage `json:"value"`
		MetricKey    string          `json:"metric_key"`
		CurrentUsage *float64        `json:"current_usage"`
		Remaining    *float64        `json:"remaining"`
		Exceeded     bool            `json:"exceeded"`
	}

	type entResponse struct {
		CustomerID   string        `json:"customer_id"`
		Sources      []string      `json:"sources"`
		Entitlements []resolvedEnt `json:"entitlements"`
	}

	type checkResponse struct {
		CustomerID   string   `json:"customer_id"`
		FeatureKey   string   `json:"feature_key"`
		Granted      bool     `json:"granted"`
		Type         string   `json:"type"`
		MetricKey    string   `json:"metric_key"`
		CurrentUsage *float64 `json:"current_usage"`
		Remaining    *float64 `json:"remaining"`
		Exceeded     bool     `json:"exceeded"`
	}

	getEntitlements := func(customerID string) entResponse {
		var resp entResponse
		status := s.do(s.jsonReq(http.MethodGet, "/v1/entitlements?customer_id="+customerID, nil), &resp)
		require.Equal(t, http.StatusOK, status, "GET /v1/entitlements for customer %s", customerID)
		return resp
	}

	checkEnt := func(customerID, featureKey string) checkResponse {
		var resp checkResponse
		url := fmt.Sprintf("/v1/entitlements/check?customer_id=%s&feature_key=%s", customerID, featureKey)
		status := s.do(s.jsonReq(http.MethodGet, url, nil), &resp)
		require.Equal(t, http.StatusOK, status, "GET /v1/entitlements/check for %s/%s", customerID, featureKey)
		return resp
	}

	// findEnt locates a resolved entitlement by feature key, or nil.
	findEnt := func(ents []resolvedEnt, key string) *resolvedEnt {
		for i := range ents {
			if ents[i].FeatureKey == key {
				return &ents[i]
			}
		}
		return nil
	}

	// ── 7. custSingle assertions ──────────────────────────────────────────────

	s.Run("single_sources_and_count", func() {
		resp := getEntitlements(custSingle.ID)
		assert.Equal(t, custSingle.ID, resp.CustomerID)
		require.Len(t, resp.Sources, 1, "single-sub customer must have exactly 1 source")
		assert.Equal(t, subSingle.ID, resp.Sources[0])
		// BASE plan defines 3 entitlements.
		assert.Len(t, resp.Entitlements, 3)
	})

	s.Run("single_sso_boolean_granted", func() {
		resp := getEntitlements(custSingle.ID)
		e := findEnt(resp.Entitlements, "sso")
		require.NotNil(t, e, "sso must be present")
		assert.Equal(t, "boolean", e.Type)
		assert.True(t, e.Granted)
		assert.Equal(t, "true", string(e.Value))
	})

	s.Run("single_api_limit_precise_usage_and_remaining", func() {
		resp := getEntitlements(custSingle.ID)
		e := findEnt(resp.Entitlements, "api_calls_limit")
		require.NotNil(t, e, "api_calls_limit must be present")
		assert.Equal(t, "limit", e.Type)
		assert.True(t, e.Granted)
		assert.Equal(t, "api_calls", e.MetricKey)

		// Limit value from plan: 5 000
		var limitVal float64
		require.NoError(t, json.Unmarshal(e.Value, &limitVal))
		assert.Equal(t, float64(5000), limitVal, "limit must be exactly 5000")

		// Usage: 3 500 events × value=1
		require.NotNil(t, e.CurrentUsage, "current_usage must be populated for limit+metric_key")
		assert.Equal(t, float64(3500), *e.CurrentUsage, "usage must match ingested event count")

		require.NotNil(t, e.Remaining)
		assert.Equal(t, float64(1500), *e.Remaining, "5000 - 3500 = 1500 remaining")
		assert.False(t, e.Exceeded, "3500 < 5000, not exceeded")
	})

	s.Run("single_custom_entitlement_json_preserved", func() {
		resp := getEntitlements(custSingle.ID)
		e := findEnt(resp.Entitlements, "rate_config")
		require.NotNil(t, e)
		assert.Equal(t, "custom", e.Type)
		assert.True(t, e.Granted)

		var cfg map[string]any
		require.NoError(t, json.Unmarshal(e.Value, &cfg))
		assert.Equal(t, float64(100), cfg["rpm"], "rpm must be 100")
		assert.Equal(t, float64(200), cfg["burst"], "burst must be 200")
	})

	s.Run("single_check_sso_granted", func() {
		resp := checkEnt(custSingle.ID, "sso")
		assert.Equal(t, custSingle.ID, resp.CustomerID)
		assert.Equal(t, "sso", resp.FeatureKey)
		assert.True(t, resp.Granted)
	})

	s.Run("single_check_analytics_not_granted", func() {
		// analytics is only in the ADDON plan; custSingle has only BASE.
		resp := checkEnt(custSingle.ID, "analytics")
		assert.False(t, resp.Granted, "analytics must not be granted without ADDON subscription")
	})

	s.Run("single_check_unknown_feature_not_granted", func() {
		resp := checkEnt(custSingle.ID, "feature_that_does_not_exist")
		assert.False(t, resp.Granted)
	})

	// ── 8. custDual assertions (BASE + ADDON subscriptions) ───────────────────

	s.Run("dual_two_sources", func() {
		resp := getEntitlements(custDual.ID)
		assert.Equal(t, custDual.ID, resp.CustomerID)
		require.Len(t, resp.Sources, 2, "dual-sub customer must have 2 source subscriptions")

		// Both sub IDs must appear.
		sourceSet := map[string]bool{}
		for _, sid := range resp.Sources {
			sourceSet[sid] = true
		}
		assert.True(t, sourceSet[subDualBase.ID], "BASE sub must be in sources")
		assert.True(t, sourceSet[subDualAddon.ID], "ADDON sub must be in sources")
	})

	s.Run("dual_api_limit_additive_sum", func() {
		resp := getEntitlements(custDual.ID)
		e := findEnt(resp.Entitlements, "api_calls_limit")
		require.NotNil(t, e)
		assert.Equal(t, "limit", e.Type)

		// SUM merge: 5 000 (BASE) + 10 000 (ADDON) = 15 000
		var limitVal float64
		require.NoError(t, json.Unmarshal(e.Value, &limitVal))
		assert.Equal(t, float64(15000), limitVal, "additive limit must be 5000+10000=15000")

		// Usage = 12 500 ingested events
		require.NotNil(t, e.CurrentUsage)
		assert.Equal(t, float64(12500), *e.CurrentUsage)

		require.NotNil(t, e.Remaining)
		assert.Equal(t, float64(2500), *e.Remaining, "15000-12500=2500 remaining")
		assert.False(t, e.Exceeded)
	})

	s.Run("dual_sso_boolean_or_merge", func() {
		// BASE has sso=true, ADDON has sso=false → OR → true.
		resp := getEntitlements(custDual.ID)
		e := findEnt(resp.Entitlements, "sso")
		require.NotNil(t, e)
		assert.True(t, e.Granted, "OR(true, false) must be true")
	})

	s.Run("dual_analytics_from_addon", func() {
		resp := getEntitlements(custDual.ID)
		e := findEnt(resp.Entitlements, "analytics")
		require.NotNil(t, e, "analytics must appear via ADDON plan")
		assert.True(t, e.Granted)
		assert.Equal(t, "boolean", e.Type)
	})

	s.Run("dual_check_api_limit_not_exceeded", func() {
		resp := checkEnt(custDual.ID, "api_calls_limit")
		assert.True(t, resp.Granted)
		assert.False(t, resp.Exceeded)
		require.NotNil(t, resp.CurrentUsage)
		assert.Equal(t, float64(12500), *resp.CurrentUsage)
	})

	// ── 9. Exceeded-limit detection ───────────────────────────────────────────
	//
	// Ingest 5 000 more events for custSingle to push usage over 5 000
	// and verify the exceeded flag flips to true.

	s.Run("single_api_limit_exceeded_after_overage", func() {
		// Additional 50 batches × 100 events = 5 000 more (total 8 500, limit 5 000)
		for b := 0; b < 50; b++ {
			batch := make([]map[string]any, 100)
			for i := range batch {
				batch[i] = map[string]any{
					"customer_id":     custSingle.ID,
					"subscription_id": subSingle.ID,
					"metric_key":      "api_calls",
					"value":           "1",
					"timestamp":       eventTS(b + 35), // unique days to avoid day-level overlap
					"idempotency_key": fmt.Sprintf("ent-single-over-b%d-e%d", b, i),
				}
			}
			sendBatch(batch)
		}

		// custSingle now has 3500 + 5000 = 8500 events.
		s.waitForEvents(custSingle.ID, 8500)

		resp := checkEnt(custSingle.ID, "api_calls_limit")
		require.NotNil(t, resp.CurrentUsage)
		assert.Equal(t, float64(8500), *resp.CurrentUsage, "usage must be 8500 after overage batch")
		assert.True(t, resp.Exceeded, "8500 > 5000 limit, must be exceeded")
		require.NotNil(t, resp.Remaining)
		assert.Equal(t, float64(-3500), *resp.Remaining, "remaining = 5000 - 8500 = -3500")
	})

	// ── 10. custNone – no subscriptions ──────────────────────────────────────

	s.Run("no_sub_resolve_returns_empty", func() {
		resp := getEntitlements(custNone.ID)
		assert.Equal(t, custNone.ID, resp.CustomerID)
		assert.Empty(t, resp.Entitlements, "customer with no subscriptions has no entitlements")
		assert.Empty(t, resp.Sources)
	})

	s.Run("no_sub_check_returns_not_granted", func() {
		for _, feature := range []string{"sso", "analytics", "api_calls_limit"} {
			resp := checkEnt(custNone.ID, feature)
			assert.False(t, resp.Granted, "feature %q must not be granted for no-sub customer", feature)
		}
	})
}
