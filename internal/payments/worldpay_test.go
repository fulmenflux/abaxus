package payments

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

// newTestWorldpayProvider builds a worldpayProvider pointed at a test-local
// URL instead of the real Payrix API — no network access, no real API key
// needed.
func newTestWorldpayProvider(baseURL string) *worldpayProvider {
	return &worldpayProvider{
		apiKey:     "test-api-key",
		merchantID: "mrch_1",
		baseURL:    baseURL,
	}
}

func TestWorldpayProvider_Name(t *testing.T) {
	p := newTestWorldpayProvider("")
	require.Equal(t, "worldpay", p.Name())
}

func TestWorldpayProvider_Charge_Approved(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/txns", r.URL.Path)
		require.Equal(t, "test-api-key", r.Header.Get("APIKEY"))

		var body map[string]any
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		require.Equal(t, "mrch_1", body["merchant"])
		require.Equal(t, "tok_1", body["token"])
		require.Equal(t, "cus_1", body["customer"])
		require.Equal(t, "USD", body["currency"])
		require.Equal(t, float64(2050), body["total"]) // $20.50 -> 2050 cents

		_ = json.NewEncoder(w).Encode(map[string]any{
			"response": map[string]any{
				"data": []map[string]any{
					{"id": "txn_123", "status": "Approved"},
				},
			},
		})
	}))
	defer server.Close()

	p := newTestWorldpayProvider(server.URL)
	result, err := p.Charge(context.Background(), ChargeParams{
		Token: "tok_1", CustomerToken: "cus_1",
		Amount: decimal.RequireFromString("20.50"), Currency: "USD",
	})
	require.NoError(t, err)
	require.Equal(t, "txn_123", result.ProviderTransactionID)
	require.Equal(t, "worldpay", result.Provider)
	require.Equal(t, "approved", result.Status)
	require.True(t, result.Amount.Equal(decimal.RequireFromString("20.50")))
	require.Equal(t, "USD", result.Currency)
}

func TestWorldpayProvider_Charge_Declined(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"response": map[string]any{
				"data": []map[string]any{
					{"id": "txn_456", "status": "Declined"},
				},
			},
		})
	}))
	defer server.Close()

	p := newTestWorldpayProvider(server.URL)
	_, err := p.Charge(context.Background(), ChargeParams{
		Token: "tok_2", Amount: decimal.NewFromInt(5), Currency: "USD",
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "declined")
}

func TestWorldpayProvider_Charge_EmptyResponseData(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"response": map[string]any{"data": []map[string]any{}},
		})
	}))
	defer server.Close()

	p := newTestWorldpayProvider(server.URL)
	_, err := p.Charge(context.Background(), ChargeParams{
		Token: "tok_3", Amount: decimal.NewFromInt(5), Currency: "USD",
	})
	require.Error(t, err)
}

func TestWorldpayProvider_Charge_HTTPError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"response": map[string]any{
				"details": []map[string]any{
					{"msg": "invalid merchant"},
				},
			},
		})
	}))
	defer server.Close()

	p := newTestWorldpayProvider(server.URL)
	_, err := p.Charge(context.Background(), ChargeParams{
		Token: "tok_4", Amount: decimal.NewFromInt(5), Currency: "USD",
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid merchant")
}

func TestNewWorldpay_TestEnvironment(t *testing.T) {
	p := newWorldpay(domain.WorldpayCredentials{APIKey: "k", MerchantID: "m", Environment: "test"})
	require.Equal(t, "https://test-api.payrix.com", p.baseURL)
}

func TestNewWorldpay_LiveEnvironment(t *testing.T) {
	p := newWorldpay(domain.WorldpayCredentials{APIKey: "k", MerchantID: "m", Environment: "live"})
	require.Equal(t, "https://api.payrix.com", p.baseURL)
}
