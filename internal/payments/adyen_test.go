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

// newTestAdyenProvider builds an adyenProvider pointed at test-local URLs
// instead of real Adyen endpoints — checkoutBaseURL and recurringBaseURL are
// precomputed fields (same pattern as newAdyen), so tests can substitute
// httptest servers without any network access.
func newTestAdyenProvider(checkoutURL, recurringURL string) *adyenProvider {
	return &adyenProvider{
		apiKey:           "test-api-key",
		merchantAccount:  "TestMerchant",
		checkoutBaseURL:  checkoutURL,
		recurringBaseURL: recurringURL,
		clientKey:        "test_client_key",
		environment:      "test",
	}
}

func TestAdyenProvider_Name(t *testing.T) {
	p := newTestAdyenProvider("", "")
	require.Equal(t, "adyen", p.Name())
}

func TestAdyenProvider_Charge_Authorised(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/payments", r.URL.Path)
		var body map[string]any
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		require.Equal(t, "TestMerchant", body["merchantAccount"])
		require.Equal(t, "test-api-key", r.Header.Get("X-API-Key"))

		amount, ok := body["amount"].(map[string]any)
		require.True(t, ok)
		require.Equal(t, "EUR", amount["currency"])
		require.Equal(t, float64(2000), amount["value"]) // 20.00 EUR -> 2000 minor units

		_ = json.NewEncoder(w).Encode(map[string]any{
			"pspReference": "psp_123",
			"resultCode":   "Authorised",
		})
	}))
	defer server.Close()

	p := newTestAdyenProvider(server.URL, "")
	result, err := p.Charge(context.Background(), ChargeParams{
		Token: "recurring_ref_1", CustomerToken: "cust_1",
		Amount: decimal.NewFromInt(20), Currency: "EUR",
	})
	require.NoError(t, err)
	require.Equal(t, "psp_123", result.ProviderTransactionID)
	require.Equal(t, "adyen", result.Provider)
	require.Equal(t, "authorised", result.Status)
	require.True(t, result.Amount.Equal(decimal.NewFromInt(20)))
	require.Equal(t, "EUR", result.Currency)
}

func TestAdyenProvider_Charge_Refused(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"resultCode":    "Refused",
			"refusalReason": "insufficient funds",
		})
	}))
	defer server.Close()

	p := newTestAdyenProvider(server.URL, "")
	_, err := p.Charge(context.Background(), ChargeParams{
		Token: "t", Amount: decimal.NewFromInt(5), Currency: "USD",
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "insufficient funds")
}

func TestAdyenProvider_Charge_HTTPError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(map[string]any{"message": "internal error", "errorCode": "999"})
	}))
	defer server.Close()

	p := newTestAdyenProvider(server.URL, "")
	_, err := p.Charge(context.Background(), ChargeParams{
		Token: "t", Amount: decimal.NewFromInt(5), Currency: "USD",
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "internal error")
}

func TestAdyenProvider_CreateSession(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/sessions", r.URL.Path)
		var body map[string]any
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		require.Equal(t, "cust_1", body["shopperReference"])
		require.Equal(t, "https://example.com/return", body["returnUrl"])

		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":          "sess_123",
			"sessionData": "opaque-data",
		})
	}))
	defer server.Close()

	p := newTestAdyenProvider(server.URL, "")
	result, err := p.CreateSession(context.Background(), SessionParams{
		CustomerID: "cust_1", ReturnURL: "https://example.com/return", Currency: "USD",
	})
	require.NoError(t, err)
	require.Equal(t, "sess_123", result.SessionID)
	require.Equal(t, "opaque-data", result.SessionData)
	require.Equal(t, "test_client_key", result.ClientKey)
	require.Equal(t, "test", result.Environment)
}

func TestAdyenProvider_CreateSession_DefaultsCurrencyToUSD(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		amount, ok := body["amount"].(map[string]any)
		require.True(t, ok)
		require.Equal(t, "USD", amount["currency"])
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "sess_1", "sessionData": "d"})
	}))
	defer server.Close()

	p := newTestAdyenProvider(server.URL, "")
	_, err := p.CreateSession(context.Background(), SessionParams{CustomerID: "c1"})
	require.NoError(t, err)
}

func TestAdyenProvider_CreateSession_EmptySessionID(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"id": ""})
	}))
	defer server.Close()

	p := newTestAdyenProvider(server.URL, "")
	_, err := p.CreateSession(context.Background(), SessionParams{CustomerID: "c1"})
	require.Error(t, err)
}

func TestAdyenProvider_FetchStoredMethod_PicksMostRecent(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/listRecurringDetails", r.URL.Path)
		var body map[string]any
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		require.Equal(t, "shopper_1", body["shopperReference"])

		_ = json.NewEncoder(w).Encode(map[string]any{
			"details": []map[string]any{
				{
					"recurringDetail": map[string]any{
						"recurringDetailReference": "ref_old",
						"variant":                  "visa",
						"creationDate":             "2024-01-01T00:00:00Z",
						"card":                     map[string]any{"number": "1111", "expiryMonth": "01", "expiryYear": "2027"},
					},
				},
				{
					"recurringDetail": map[string]any{
						"recurringDetailReference": "ref_new",
						"paymentMethodVariant":     "mc",
						"creationDate":             "2025-06-01T00:00:00Z",
						"card":                     map[string]any{"number": "4444", "expiryMonth": "12", "expiryYear": "2028"},
					},
				},
			},
		})
	}))
	defer server.Close()

	p := newTestAdyenProvider("", server.URL)
	result, err := p.FetchStoredMethod(context.Background(), "shopper_1")
	require.NoError(t, err)
	require.Equal(t, "ref_new", result.ProviderMethodReference, "must pick the most recently created method")
	require.Equal(t, "mc", result.Brand)
	require.Equal(t, "4444", result.Last4)
	require.Equal(t, 12, result.ExpiryMonth)
	require.Equal(t, 2028, result.ExpiryYear)
}

func TestAdyenProvider_FetchStoredMethod_NoneFound(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"details": []map[string]any{}})
	}))
	defer server.Close()

	p := newTestAdyenProvider("", server.URL)
	_, err := p.FetchStoredMethod(context.Background(), "shopper_1")
	require.Error(t, err)
}

func TestNewAdyen_TestEnvironment(t *testing.T) {
	p := newAdyen(domain.AdyenCredentials{
		APIKey: "k", MerchantAccount: "m", Environment: "test", ClientKey: "ck",
	})
	require.Equal(t, "https://checkout-test.adyen.com/v71", p.checkoutBaseURL)
	require.Equal(t, "https://pal-test.adyen.com/pal/servlet/Recurring/v68", p.recurringBaseURL)
}

func TestNewAdyen_LiveEnvironment(t *testing.T) {
	p := newAdyen(domain.AdyenCredentials{
		APIKey: "k", MerchantAccount: "m", Environment: "live", LiveURLPrefix: "myprefix", ClientKey: "ck",
	})
	require.Equal(t, "https://myprefix-checkout-live.adyenpayments.com/checkout/v71", p.checkoutBaseURL)
	require.Equal(t, "https://pal-live.adyen.com/pal/servlet/Recurring/v68", p.recurringBaseURL)
}

func TestNewAdyen_LiveEnvironmentWithoutPrefixFallsBackToTestCheckout(t *testing.T) {
	p := newAdyen(domain.AdyenCredentials{
		APIKey: "k", MerchantAccount: "m", Environment: "live",
	})
	require.Equal(t, "https://checkout-test.adyen.com/v71", p.checkoutBaseURL)
	require.Equal(t, "https://pal-live.adyen.com/pal/servlet/Recurring/v68", p.recurringBaseURL)
}
