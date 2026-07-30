package payments

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
	stripe "github.com/stripe/stripe-go/v76"
	"github.com/stripe/stripe-go/v76/client"
)

// newTestStripeProvider builds a stripeProvider whose client talks to a
// local httptest server instead of the real Stripe API — no network access,
// no real API key needed.
func newTestStripeProvider(t *testing.T, handler http.HandlerFunc) *stripeProvider {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	backend := stripe.GetBackendWithConfig(stripe.APIBackend, &stripe.BackendConfig{
		URL:               stripe.String(server.URL),
		HTTPClient:        server.Client(),
		MaxNetworkRetries: stripe.Int64(0),
	})
	sc := client.New("sk_test_fake", &stripe.Backends{API: backend})
	return &stripeProvider{sc: sc}
}

func TestStripeProvider_Name(t *testing.T) {
	p := &stripeProvider{}
	require.Equal(t, "stripe", p.Name())
}

func TestStripeProvider_Charge_Success(t *testing.T) {
	p := newTestStripeProvider(t, func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, http.MethodPost, r.Method)
		require.NoError(t, r.ParseForm())
		require.Equal(t, "1050", r.FormValue("amount")) // $10.50 -> 1050 cents
		require.Equal(t, "usd", r.FormValue("currency"))
		require.Equal(t, "pm_123", r.FormValue("payment_method"))
		require.Equal(t, "cus_123", r.FormValue("customer"))
		require.Equal(t, "true", r.FormValue("confirm"))
		require.Equal(t, "true", r.FormValue("off_session"))

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":     "pi_123",
			"object": "payment_intent",
			"status": "succeeded",
		})
	})

	result, err := p.Charge(context.Background(), ChargeParams{
		Token: "pm_123", CustomerToken: "cus_123",
		Amount: decimal.RequireFromString("10.50"), Currency: "USD",
	})
	require.NoError(t, err)
	require.Equal(t, "pi_123", result.ProviderTransactionID)
	require.Equal(t, "stripe", result.Provider)
	require.Equal(t, "succeeded", result.Status)
	require.True(t, result.Amount.Equal(decimal.RequireFromString("10.50")))
	require.Equal(t, "USD", result.Currency)
}

func TestStripeProvider_Charge_NoCustomerToken(t *testing.T) {
	p := newTestStripeProvider(t, func(w http.ResponseWriter, r *http.Request) {
		require.NoError(t, r.ParseForm())
		require.Empty(t, r.FormValue("customer"), "customer param must be omitted when CustomerToken is empty")

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "pi_456", "status": "succeeded"})
	})

	_, err := p.Charge(context.Background(), ChargeParams{
		Token: "pm_456", Amount: decimal.NewFromInt(1), Currency: "USD",
	})
	require.NoError(t, err)
}

func TestStripeProvider_Charge_Declined(t *testing.T) {
	p := newTestStripeProvider(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusPaymentRequired)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"type":    "card_error",
				"code":    "card_declined",
				"message": "Your card was declined.",
			},
		})
	})

	_, err := p.Charge(context.Background(), ChargeParams{
		Token: "pm_789", Amount: decimal.NewFromInt(5), Currency: "USD",
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "card was declined")
}
