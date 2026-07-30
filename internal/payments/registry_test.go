package payments

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/shopspring/decimal"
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
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if p.Name() != "fake" {
		t.Fatalf("got provider name %q, want %q", p.Name(), "fake")
	}
	result, err := p.Charge(context.Background(), ChargeParams{Amount: decimal.NewFromInt(10), Currency: "USD"})
	if err != nil {
		t.Fatalf("unexpected charge error: %v", err)
	}
	if result.Provider != "fake" {
		t.Fatalf("got charge provider %q, want %q", result.Provider, "fake")
	}
}

func TestProvidersRegistry_UnknownProvider(t *testing.T) {
	r := NewProvidersRegistry()
	_, err := r.New("nonexistent", json.RawMessage(`{}`))
	if !errors.Is(err, ErrUnsupportedProvider) {
		t.Fatalf("expected ErrUnsupportedProvider, got %v", err)
	}
}

func TestDefaultRegistry_BuiltinsResolve(t *testing.T) {
	r := DefaultRegistry()

	if _, err := r.New("stripe", json.RawMessage(`{"secret_key":"sk_test_x"}`)); err != nil {
		t.Fatalf("stripe factory failed: %v", err)
	}
	if _, err := r.New("adyen", json.RawMessage(`{"api_key":"key123","merchant_account":"MerchantX"}`)); err != nil {
		t.Fatalf("adyen factory failed: %v", err)
	}
}

func TestNewStripeFromSettings_MissingSecretKey(t *testing.T) {
	if _, err := newStripeFromSettings(json.RawMessage(`{}`)); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("expected ErrInvalidCredentials, got %v", err)
	}
}

func TestNewAdyenFromSettings_MissingAPIKey(t *testing.T) {
	if _, err := newAdyenFromSettings(json.RawMessage(`{}`)); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("expected ErrInvalidCredentials, got %v", err)
	}
}
