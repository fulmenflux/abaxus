package payments

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

// fakeProvider proves a new provider can be registered and resolved without
// Service (or anything in this package) knowing its concrete type.
type fakeProvider struct{ name string }

func (f *fakeProvider) Name() string { return f.name }

func (f *fakeProvider) Charge(_ context.Context, params ChargeParams) (ChargeResult, error) {
	return ChargeResult{
		Provider: f.name, ProviderTransactionID: "fake_txn",
		Amount: params.Amount, Currency: params.Currency, Status: "succeeded",
	}, nil
}

func TestProvidersRegistry_RegisterAndResolve(t *testing.T) {
	r := NewProvidersRegistry()
	r.Register("fake", func(json.RawMessage) (Provider, error) {
		return &fakeProvider{name: "fake"}, nil
	})

	p, err := r.New("fake", json.RawMessage(`{}`))
	require.NoError(t, err)
	require.Equal(t, "fake", p.Name())

	result, err := p.Charge(context.Background(), ChargeParams{Amount: decimal.NewFromInt(10), Currency: "USD"})
	require.NoError(t, err)
	require.Equal(t, "fake", result.Provider)
}

func TestProvidersRegistry_UnknownProvider(t *testing.T) {
	r := NewProvidersRegistry()
	_, err := r.New("nonexistent", json.RawMessage(`{}`))
	require.ErrorIs(t, err, ErrUnsupportedProvider)
}

func TestProvidersRegistry_RegisterReplacesExisting(t *testing.T) {
	r := NewProvidersRegistry()
	r.Register("fake", func(json.RawMessage) (Provider, error) { return &fakeProvider{name: "v1"}, nil })
	r.Register("fake", func(json.RawMessage) (Provider, error) { return &fakeProvider{name: "v2"}, nil })

	p, err := r.New("fake", json.RawMessage(`{}`))
	require.NoError(t, err)
	require.Equal(t, "v2", p.Name(), "second Register call for the same name must replace the first")
}

func TestDefaultRegistry_BuiltinsResolve(t *testing.T) {
	r := DefaultRegistry()

	stripeProvider, err := r.New("stripe", json.RawMessage(`{"secret_key":"sk_test_x"}`))
	require.NoError(t, err)
	require.Equal(t, "stripe", stripeProvider.Name())

	adyenProvider, err := r.New("adyen", json.RawMessage(`{"api_key":"key123","merchant_account":"MerchantX"}`))
	require.NoError(t, err)
	require.Equal(t, "adyen", adyenProvider.Name())

	worldpayProvider, err := r.New("worldpay", json.RawMessage(`{"api_key":"key123","merchant_id":"mrch_1"}`))
	require.NoError(t, err)
	require.Equal(t, "worldpay", worldpayProvider.Name())
}

func TestNewStripeFromSettings_MissingSecretKey(t *testing.T) {
	_, err := newStripeFromSettings(json.RawMessage(`{}`))
	require.ErrorIs(t, err, ErrInvalidCredentials)
}

func TestNewStripeFromSettings_MalformedJSON(t *testing.T) {
	_, err := newStripeFromSettings(json.RawMessage(`not json`))
	require.ErrorIs(t, err, ErrInvalidCredentials)
}

func TestNewAdyenFromSettings_MissingAPIKey(t *testing.T) {
	_, err := newAdyenFromSettings(json.RawMessage(`{}`))
	require.ErrorIs(t, err, ErrInvalidCredentials)
}

func TestNewAdyenFromSettings_MalformedJSON(t *testing.T) {
	_, err := newAdyenFromSettings(json.RawMessage(`not json`))
	require.ErrorIs(t, err, ErrInvalidCredentials)
}

func TestNewWorldpayFromSettings_MissingMerchantID(t *testing.T) {
	_, err := newWorldpayFromSettings(json.RawMessage(`{"api_key":"key123"}`))
	require.ErrorIs(t, err, ErrInvalidCredentials)
}

func TestNewWorldpayFromSettings_MissingAPIKey(t *testing.T) {
	_, err := newWorldpayFromSettings(json.RawMessage(`{"merchant_id":"mrch_1"}`))
	require.ErrorIs(t, err, ErrInvalidCredentials)
}

func TestNewWorldpayFromSettings_MalformedJSON(t *testing.T) {
	_, err := newWorldpayFromSettings(json.RawMessage(`not json`))
	require.ErrorIs(t, err, ErrInvalidCredentials)
}
