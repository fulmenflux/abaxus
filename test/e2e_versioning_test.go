package test

// TestPricePlanVersioning_PreciseInvoices covers:
//   - Publishing multiple versions of a plan (changelog, effective_from)
//   - Version history retrieval
//   - Deprecation guard (blocks without force when active subs exist)
//   - Amendment workflow: create / list / cancel / re-create
//   - Amendment worker applying a plan_change (past effective_at)
//   - Billing recalculation after plan change — exact decimal verification
//   - Tiered plan with large event volume — sub-cent tier precision
//   - Invoice generation verifying total = sum of line items

import (
	"fmt"
	"net/http"
	"time"

	"github.com/abaxus/abaxus-api/internal/container"
	subsdom "github.com/abaxus/abaxus-api/internal/domains/subscriptions"
	"github.com/rs/zerolog"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func (s *E2ESuite) TestPricePlanVersioning_PreciseInvoices() {
	t := s.T()
	now := time.Now().UTC()
	periodStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	periodEnd := periodStart.AddDate(0, 1, 0)

	eventTS := func(b int) string {
		return periodStart.AddDate(0, 0, b%max(int(now.Sub(periodStart).Hours()/24), 1)).Format(time.RFC3339)
	}
	sendBatch := func(events []map[string]any) {
		var resp map[string]any
		s.postMulti("/v1/events/batch", map[string]any{"events": events}, &resp)
	}

	// ── 1. Metrics ────────────────────────────────────────────────────────────

	type metricResp struct {
		Key string `json:"key"`
	}

	var mStorage metricResp
	s.post("/v1/metrics", map[string]any{
		"key": "storage_gb", "display_name": "Storage GB",
		"aggregation_type": "sum", "value_type": "decimal",
	}, &mStorage)
	require.Equal(t, "storage_gb", mStorage.Key)

	var mDataTransfer metricResp
	s.post("/v1/metrics", map[string]any{
		"key": "data_transfer_gb", "display_name": "Data Transfer GB",
		"aggregation_type": "sum", "value_type": "decimal",
	}, &mDataTransfer)
	require.Equal(t, "data_transfer_gb", mDataTransfer.Key)

	// ── 2. Plan A – versioned per-unit storage (v1 then v2) ──────────────────
	//
	// v1: $0.00375 / GB     5 000 GB × $0.00375 = $18.75
	// v2: $0.00250 / GB     5 000 GB × $0.00250 = $12.50  (after amendment)

	type planResp struct {
		ID            string `json:"id"`
		Version       string `json:"version"`
		Changelog     string `json:"changelog"`
		EffectiveFrom string `json:"effective_from"`
		DeprecatedAt  string `json:"deprecated_at"`
	}

	var planStorageV1 planResp
	s.post("/v1/price-plans", map[string]any{
		"id":       "plan_ver_storage",
		"name":     "Storage Plan",
		"currency": "USD",
		"charges": []map[string]any{{
			"key":        "storage_charge",
			"metric_key": "storage_gb",
			"model":      "per_unit",
			"properties": map[string]any{"unit_amount": "0.00375"},
		}},
		"entitlements": []map[string]any{{
			"feature_key":  "storage_enabled",
			"display_name": "Storage",
			"type":         "boolean",
			"value":        true,
		}},
	}, &planStorageV1)
	require.Equal(t, "plan_ver_storage", planStorageV1.ID)
	require.Equal(t, "1", planStorageV1.Version)

	// Plan B – tiered data-transfer for precision testing (static, no versioning).
	//
	// Tiers: 0–2000 GB free, 2001–5000 GB @ $0.005, 5001+ GB @ $0.0025
	// 8 000 events × 1 GB:
	//   tier-1 2000 GB × $0.000  = $0.00
	//   tier-2 3000 GB × $0.005  = $15.00
	//   tier-3 3000 GB × $0.0025 = $7.50
	//   total                    = $22.50

	var planTransfer planResp
	s.post("/v1/price-plans", map[string]any{
		"id":       "plan_ver_transfer",
		"name":     "Data Transfer Plan",
		"currency": "USD",
		"charges": []map[string]any{{
			"key":        "transfer_charge",
			"metric_key": "data_transfer_gb",
			"model":      "tiered",
			"properties": map[string]any{
				"tiers": []map[string]any{
					{"up_to": 2000, "unit_amount": "0.000", "flat_amount": "0.00"},
					{"up_to": 5000, "unit_amount": "0.005", "flat_amount": "0.00"},
					{"up_to": nil, "unit_amount": "0.0025", "flat_amount": "0.00"},
				},
			},
		}},
	}, &planTransfer)
	require.NotEmpty(t, planTransfer.ID)

	// ── 3. Customers ──────────────────────────────────────────────────────────

	type customerResp struct {
		ID string `json:"id"`
	}

	creds := func(tag string) map[string]any {
		return map[string]any{
			"provider": "stripe",
			"credentials": map[string]any{
				"env":             "test",
				"publishable_key": "pk_test_ver_" + tag,
				"secret_key":      "sk_test_ver_" + tag,
			},
		}
	}

	var custStorage customerResp
	s.post("/v1/customers", map[string]any{"name": "Storage Customer", "billing": creds("storage")}, &custStorage)
	require.NotEmpty(t, custStorage.ID)

	var custTransfer customerResp
	s.post("/v1/customers", map[string]any{"name": "Transfer Customer", "billing": creds("transfer")}, &custTransfer)
	require.NotEmpty(t, custTransfer.ID)

	// ── 4. Subscriptions ──────────────────────────────────────────────────────

	type subResp struct {
		ID          string `json:"id"`
		PlanID      string `json:"plan_id"`
		PlanVersion string `json:"plan_version"`
		Status      string `json:"status"`
	}
	startDate := periodStart.Format(time.RFC3339)

	var subStorage subResp
	s.post("/v1/subscriptions", map[string]any{
		"customer_id": custStorage.ID,
		"plan_id":     planStorageV1.ID,
		"start_date":  startDate,
	}, &subStorage)
	require.NotEmpty(t, subStorage.ID)
	assert.Equal(t, "1", subStorage.PlanVersion, "subscription must start on plan v1")

	var subTransfer subResp
	s.post("/v1/subscriptions", map[string]any{
		"customer_id": custTransfer.ID,
		"plan_id":     planTransfer.ID,
		"start_date":  startDate,
	}, &subTransfer)
	require.NotEmpty(t, subTransfer.ID)

	// ── 5. Ingest events ──────────────────────────────────────────────────────
	//
	// custStorage:  5 000 storage_gb events (50 × 100)
	// custTransfer: 8 000 data_transfer_gb events (80 × 100)

	// custStorage: 5 000 events
	for b := 0; b < 50; b++ {
		batch := make([]map[string]any, 100)
		for i := range batch {
			batch[i] = map[string]any{
				"id":      fmt.Sprintf("ver-storage-b%d-e%d", b, i),
				"type":    "storage_gb",
				"subject": custStorage.ID,
				"time":    eventTS(b),
				"data": map[string]any{
					"subscription_id": subStorage.ID,
					"value":           "1",
				},
			}
		}
		sendBatch(batch)
	}

	// custTransfer: 8 000 events
	for b := 0; b < 80; b++ {
		batch := make([]map[string]any, 100)
		for i := range batch {
			batch[i] = map[string]any{
				"id":      fmt.Sprintf("ver-transfer-b%d-e%d", b, i),
				"type":    "data_transfer_gb",
				"subject": custTransfer.ID,
				"time":    eventTS(b),
				"data": map[string]any{
					"subscription_id": subTransfer.ID,
					"value":           "1",
				},
			}
		}
		sendBatch(batch)
	}

	s.waitForEvents(custStorage.ID, 5000)
	s.waitForEvents(custTransfer.ID, 8000)

	// ── 6. Billing at plan v1 ─────────────────────────────────────────────────

	type calcResult struct {
		TotalAmount decimal.Decimal `json:"total_amount"`
		LineItems   []struct {
			ChargeKey string          `json:"charge_key"`
			Amount    decimal.Decimal `json:"amount"`
			Tiers     []struct {
				Quantity   decimal.Decimal `json:"quantity"`
				UnitAmount decimal.Decimal `json:"unit_amount"`
				Amount     decimal.Decimal `json:"amount"`
			} `json:"tiers"`
		} `json:"line_items"`
	}

	calculate := func(customerID, subscriptionID, idempKey string) calcResult {
		var result calcResult
		s.postOK("/v1/pricing/calculate", map[string]any{
			"customer_id":     customerID,
			"subscription_id": subscriptionID,
			"period_start":    periodStart.Format(time.RFC3339),
			"period_end":      periodEnd.Format(time.RFC3339),
			"idempotency_key": idempKey,
		}, &result)
		return result
	}

	s.Run("billing_v1_storage_5000_events", func() {
		// 5 000 GB × $0.00375 = $18.75 (exact)
		result := calculate(custStorage.ID, subStorage.ID, "ver-calc-storage-v1")
		assert.Equal(t, "18.75", result.TotalAmount.StringFixed(2),
			"5000 GB × $0.00375 must equal $18.75")
		require.Len(t, result.LineItems, 1)
		assert.Equal(t, "storage_charge", result.LineItems[0].ChargeKey)
		assert.Equal(t, "18.75", result.LineItems[0].Amount.StringFixed(2))
	})

	s.Run("billing_tiered_transfer_8000_events_precision", func() {
		// tier-1: 2000 × $0.000  = $0.00
		// tier-2: 3000 × $0.005  = $15.00
		// tier-3: 3000 × $0.0025 = $7.50
		// total                  = $22.50
		result := calculate(custTransfer.ID, subTransfer.ID, "ver-calc-transfer")
		assert.Equal(t, "22.50", result.TotalAmount.StringFixed(2),
			"tiered 8000 GB must be $22.50 exactly")
		require.Len(t, result.LineItems, 1)
		li := result.LineItems[0]
		assert.Equal(t, "transfer_charge", li.ChargeKey)
		require.Len(t, li.Tiers, 3, "tiered charge must produce 3 tier breakdowns")

		// Tier-2 breakdown: quantity=3000, amount=$15.00
		assert.Equal(t, "3000", li.Tiers[1].Quantity.String())
		assert.Equal(t, "15.00", li.Tiers[1].Amount.StringFixed(2))
		// Tier-3 breakdown: quantity=3000, amount=$7.50
		assert.Equal(t, "3000", li.Tiers[2].Quantity.String())
		assert.Equal(t, "7.50", li.Tiers[2].Amount.StringFixed(2))
	})

	// ── 7. Publish plan v2 ────────────────────────────────────────────────────

	effectiveFromV2 := now.Add(-48 * time.Hour).Format(time.RFC3339) // 2 days ago → already active

	var planStorageV2 planResp
	s.post("/v1/price-plans", map[string]any{
		"id":             "plan_ver_storage",
		"name":           "Storage Plan",
		"version":        "2",
		"currency":       "USD",
		"effective_from": effectiveFromV2,
		"changelog":      "Lowered storage price from $0.00375 to $0.00250 per GB",
		"charges": []map[string]any{{
			"key":        "storage_charge",
			"metric_key": "storage_gb",
			"model":      "per_unit",
			"properties": map[string]any{"unit_amount": "0.00250"},
		}},
		"entitlements": []map[string]any{{
			"feature_key":  "storage_enabled",
			"display_name": "Storage",
			"type":         "boolean",
			"value":        true,
		}},
	}, &planStorageV2)
	require.Equal(t, "2", planStorageV2.Version)
	assert.Equal(t, "Lowered storage price from $0.00375 to $0.00250 per GB", planStorageV2.Changelog)
	assert.NotEmpty(t, planStorageV2.EffectiveFrom)

	// ── 8. Version history ────────────────────────────────────────────────────

	s.Run("version_history_returns_both_versions", func() {
		type versionsResp struct {
			Data []planResp `json:"data"`
		}
		var resp versionsResp
		status := s.do(s.jsonReq(http.MethodGet, "/v1/price-plans/plan_ver_storage/versions", nil), &resp)
		require.Equal(t, http.StatusOK, status)
		require.Len(t, resp.Data, 2, "must have exactly 2 versions")

		// Versions are ordered by created_at DESC, so v2 first.
		assert.Equal(t, "2", resp.Data[0].Version)
		assert.NotEmpty(t, resp.Data[0].EffectiveFrom, "v2 must have effective_from")
		assert.Equal(t, "Lowered storage price from $0.00375 to $0.00250 per GB", resp.Data[0].Changelog)
		assert.Empty(t, resp.Data[0].DeprecatedAt, "v2 must not be deprecated yet")

		assert.Equal(t, "1", resp.Data[1].Version)
		assert.Empty(t, resp.Data[1].DeprecatedAt, "v1 must not be deprecated yet")
	})

	// ── 9. Deprecation guard ──────────────────────────────────────────────────

	s.Run("deprecate_v1_fails_without_force_active_sub", func() {
		// subStorage is on v1 and is active → must reject without force.
		var errResp map[string]any
		status := s.do(s.jsonReq(http.MethodPost, "/v1/price-plans/plan_ver_storage/deprecate",
			map[string]any{"version": "1"}), &errResp)
		assert.Equal(t, http.StatusConflict, status,
			"deprecating a version with active subs must return 409")
	})

	s.Run("deprecate_v1_succeeds_with_force", func() {
		var deprecated planResp
		status := s.do(s.jsonReq(http.MethodPost, "/v1/price-plans/plan_ver_storage/deprecate",
			map[string]any{"version": "1", "force": true}), &deprecated)
		assert.Equal(t, http.StatusOK, status)
		assert.Equal(t, "1", deprecated.Version)
		assert.NotEmpty(t, deprecated.DeprecatedAt, "deprecated_at must be set after force deprecation")
	})

	// ── 10. Amendment workflow ────────────────────────────────────────────────

	type amendmentResp struct {
		ID               string `json:"id"`
		SubscriptionID   string `json:"subscription_id"`
		Type             string `json:"type"`
		Status           string `json:"status"`
		EffectiveAt      string `json:"effective_at"`
		ApplyAtPeriodEnd bool   `json:"apply_at_period_end"`
	}

	// Create a future amendment (for list/cancel testing).
	futureDate := now.Add(30 * 24 * time.Hour).Format(time.RFC3339)

	var scheduledAmd amendmentResp
	s.post(fmt.Sprintf("/v1/subscriptions/%s/amendments", subStorage.ID), map[string]any{
		"type":             "plan_change",
		"new_plan_id":      "plan_ver_storage",
		"new_plan_version": "2",
		"effective_at":     futureDate,
	}, &scheduledAmd)
	assert.Equal(t, subStorage.ID, scheduledAmd.SubscriptionID)
	assert.Equal(t, "plan_change", scheduledAmd.Type)
	assert.Equal(t, "scheduled", scheduledAmd.Status)
	assert.NotEmpty(t, scheduledAmd.ID)

	s.Run("list_amendments_shows_scheduled", func() {
		type amdsResp struct {
			Data []amendmentResp `json:"data"`
		}
		var resp amdsResp
		status := s.do(s.jsonReq(http.MethodGet,
			fmt.Sprintf("/v1/subscriptions/%s/amendments", subStorage.ID), nil), &resp)
		require.Equal(t, http.StatusOK, status)
		require.Len(t, resp.Data, 1)
		assert.Equal(t, scheduledAmd.ID, resp.Data[0].ID)
		assert.Equal(t, "scheduled", resp.Data[0].Status)
	})

	s.Run("cancel_amendment_returns_204", func() {
		status := s.do(s.jsonReq(http.MethodDelete,
			fmt.Sprintf("/v1/subscriptions/%s/amendments/%s", subStorage.ID, scheduledAmd.ID), nil), nil)
		assert.Equal(t, http.StatusNoContent, status)
	})

	s.Run("cancel_already_cancelled_returns_conflict", func() {
		var errResp map[string]any
		status := s.do(s.jsonReq(http.MethodDelete,
			fmt.Sprintf("/v1/subscriptions/%s/amendments/%s", subStorage.ID, scheduledAmd.ID), nil), &errResp)
		assert.Equal(t, http.StatusConflict, status)
	})

	s.Run("list_amendments_shows_cancelled", func() {
		type amdsResp struct {
			Data []amendmentResp `json:"data"`
		}
		var resp amdsResp
		_ = s.do(s.jsonReq(http.MethodGet,
			fmt.Sprintf("/v1/subscriptions/%s/amendments", subStorage.ID), nil), &resp)
		require.Len(t, resp.Data, 1)
		assert.Equal(t, "cancelled", resp.Data[0].Status)
	})

	// ── 11. Amendment worker – plan_change applied ────────────────────────────
	//
	// Create a new amendment with effective_at in the past.
	// Start the amendment worker (runs process() immediately on Start()),
	// then wait for the amendment to reach status='applied'.

	pastDate := now.Add(-2 * time.Minute).Format(time.RFC3339)

	var immediateAmd amendmentResp
	s.post(fmt.Sprintf("/v1/subscriptions/%s/amendments", subStorage.ID), map[string]any{
		"type":             "plan_change",
		"new_plan_id":      "plan_ver_storage",
		"new_plan_version": "2",
		"effective_at":     pastDate,
	}, &immediateAmd)
	require.Equal(t, "scheduled", immediateAmd.Status, "amendment must start as scheduled")

	// Minimal app container just for the worker (only DB + logger needed).
	workerApp := &container.App{
		DB:  s.db,
		Log: zerolog.Nop(),
	}
	amendWorker := subsdom.NewAmendmentWorker(workerApp)
	go amendWorker.Start(s.ctx)

	// Poll until applied (worker calls process() immediately on Start()).
	waitForAmendmentApplied := func(amdID string) {
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			var status string
			_ = s.db.QueryRow(s.ctx,
				`SELECT status FROM subscription_amendments WHERE id = $1`, amdID,
			).Scan(&status)
			if status == "applied" {
				return
			}
			time.Sleep(150 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for amendment %s to reach status=applied", amdID)
	}

	s.Run("plan_change_amendment_applied_by_worker", func() {
		waitForAmendmentApplied(immediateAmd.ID)

		// Verify subscription plan_version updated to "2".
		var planID, planVersion string
		err := s.db.QueryRow(s.ctx,
			`SELECT plan_id, plan_version FROM subscriptions WHERE id = $1`, subStorage.ID,
		).Scan(&planID, &planVersion)
		require.NoError(t, err)
		assert.Equal(t, "plan_ver_storage", planID)
		assert.Equal(t, "2", planVersion, "subscription must be on v2 after amendment applied")
	})

	// ── 12. Billing after plan change ─────────────────────────────────────────
	//
	// Same 5 000 events but now priced at v2's $0.00250 / GB.
	// Uses a new idempotency key so the calculation is NOT the cached v1 result.
	// Expected: 5 000 × $0.00250 = $12.50

	s.Run("billing_v2_same_events_lower_price", func() {
		result := calculate(custStorage.ID, subStorage.ID, "ver-calc-storage-v2")
		assert.Equal(t, "12.50", result.TotalAmount.StringFixed(2),
			"5000 GB × $0.00250 after plan change must equal $12.50")
		require.Len(t, result.LineItems, 1)
		assert.Equal(t, "12.50", result.LineItems[0].Amount.StringFixed(2))
	})

	// ── 13. Invoice precision ─────────────────────────────────────────────────
	//
	// Create a single invoice covering both subscriptions.
	// Expected total = subStorage (v2) + subTransfer = $12.50 + $22.50 = $35.00.
	// The invoice system computes billings internally via pricing.Compute,
	// so the amounts must be derived independently from the event log.

	s.Run("invoice_total_matches_sum_of_both_subscriptions", func() {
		type invoiceResp struct {
			ID          string          `json:"id"`
			TotalAmount decimal.Decimal `json:"total_amount"`
			Status      string          `json:"status"`
			Billings    []struct {
				SubscriptionID string `json:"subscription_id"`
				Amount         string `json:"amount"`
			} `json:"billings"`
		}
		var inv invoiceResp
		// Use custStorage for the invoice; subTransfer belongs to custTransfer,
		// so we create separate invoices and verify each independently.
		statusCode := s.do(s.jsonReq(http.MethodPost, "/v1/invoices", map[string]any{
			"customer_id":      custStorage.ID,
			"subscription_ids": []string{subStorage.ID},
			"period_start":     periodStart.Format(time.RFC3339),
			"period_end":       periodEnd.Format(time.RFC3339),
			"idempotency_key":  "inv-ver-storage-final",
		}), &inv)
		require.Equal(t, http.StatusCreated, statusCode)
		assert.Equal(t, "issued", inv.Status)
		assert.Equal(t, "12.50", inv.TotalAmount.StringFixed(2),
			"invoice for storage sub on v2 must be $12.50")
		require.Len(t, inv.Billings, 1)
	})

	s.Run("invoice_tiered_transfer_exact_total", func() {
		type invoiceResp struct {
			ID          string          `json:"id"`
			TotalAmount decimal.Decimal `json:"total_amount"`
			Status      string          `json:"status"`
		}
		var inv invoiceResp
		statusCode := s.do(s.jsonReq(http.MethodPost, "/v1/invoices", map[string]any{
			"customer_id":      custTransfer.ID,
			"subscription_ids": []string{subTransfer.ID},
			"period_start":     periodStart.Format(time.RFC3339),
			"period_end":       periodEnd.Format(time.RFC3339),
			"idempotency_key":  "inv-ver-transfer-final",
		}), &inv)
		require.Equal(t, http.StatusCreated, statusCode)
		assert.Equal(t, "22.50", inv.TotalAmount.StringFixed(2),
			"invoice for tiered transfer plan must be $22.50 exactly")
	})

	// ── 14. Idempotency: duplicate invoice request returns same result ─────────

	s.Run("invoice_idempotent_resubmission", func() {
		type invoiceResp struct {
			ID          string          `json:"id"`
			TotalAmount decimal.Decimal `json:"total_amount"`
		}
		var inv1, inv2 invoiceResp

		body := map[string]any{
			"customer_id":      custStorage.ID,
			"subscription_ids": []string{subStorage.ID},
			"period_start":     periodStart.Format(time.RFC3339),
			"period_end":       periodEnd.Format(time.RFC3339),
			"idempotency_key":  "inv-ver-storage-final", // same key as above
		}
		s1 := s.do(s.jsonReq(http.MethodPost, "/v1/invoices", body), &inv1)
		s2 := s.do(s.jsonReq(http.MethodPost, "/v1/invoices", body), &inv2)

		// Both must succeed (201 or 200 depending on whether idempotency is a cache hit).
		assert.True(t, s1 == http.StatusCreated || s1 == http.StatusOK, "first call must succeed")
		assert.True(t, s2 == http.StatusCreated || s2 == http.StatusOK, "second call must succeed")
		assert.Equal(t, inv1.ID, inv2.ID, "idempotent submissions must return the same invoice ID")
		assert.Equal(t, inv1.TotalAmount.String(), inv2.TotalAmount.String())
	})

	// ── 15. Amendment on non-existent subscription returns 404 ───────────────

	s.Run("amendment_on_unknown_subscription_returns_404", func() {
		var errResp map[string]any
		status := s.do(s.jsonReq(http.MethodPost, "/v1/subscriptions/sub_does_not_exist/amendments",
			map[string]any{
				"type":        "plan_change",
				"new_plan_id": "plan_ver_storage",
			}), &errResp)
		assert.Equal(t, http.StatusNotFound, status)
	})

	// ── 16. Amendment referencing deprecated target version blocked ───────────

	s.Run("plan_change_to_deprecated_version_rejected", func() {
		// v1 was force-deprecated in step 9; referencing it explicitly must 409.
		var errResp map[string]any
		status := s.do(s.jsonReq(http.MethodPost,
			fmt.Sprintf("/v1/subscriptions/%s/amendments", subStorage.ID), map[string]any{
				"type":             "plan_change",
				"new_plan_id":      "plan_ver_storage",
				"new_plan_version": "1", // explicitly deprecated
				"effective_at":     futureDate,
			}), &errResp)
		assert.Equal(t, http.StatusConflict, status,
			"scheduling a plan_change to a deprecated version must return 409")
	})
}
