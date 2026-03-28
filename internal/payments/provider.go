// Package payments defines the payment-provider abstraction and a service that
// resolves the right provider for a given customer at runtime.
package payments

import (
	"context"
	"errors"

	"github.com/shopspring/decimal"
)

// ── Public types ──────────────────────────────────────────────────────────────

// ChargeParams is the input to Provider.Charge.
type ChargeParams struct {
	// Token is the provider-issued payment method token (e.g. Stripe pm_xxx),
	// already decrypted from the database.
	Token string
	// CustomerToken is the provider-side customer ID (e.g. Stripe cus_xxx).
	// Required by Stripe to reuse an attached PaymentMethod off-session.
	CustomerToken string
	Amount        decimal.Decimal
	Currency      string // ISO 4217, e.g. "USD"
}

// ChargeResult is returned by a successful Provider.Charge call.
type ChargeResult struct {
	// ProviderTransactionID is the provider's own ID for the charge
	// (e.g. Stripe PaymentIntent ID pi_xxx).
	ProviderTransactionID string
	Provider              string // canonical name, e.g. "stripe"
	Status                string
	Amount                decimal.Decimal
	Currency              string
}

// Provider is the payment abstraction that every billing integration implements.
// A provider instance is scoped to a single set of credentials (one customer /
// one API key pair) so it is safe to call from concurrent goroutines.
type Provider interface {
	// Name returns the canonical provider identifier, e.g. "stripe".
	Name() string

	// Charge creates and immediately confirms a payment for the given amount,
	// using the pre-decrypted payment-method token in params.
	Charge(ctx context.Context, params ChargeParams) (ChargeResult, error)
}

// ── Sentinel errors ───────────────────────────────────────────────────────────

// ErrNoPaymentMethod is returned when the customer has no stored payment method.
var ErrNoPaymentMethod = errors.New("no payment method on file for this customer")

// ErrUnsupportedProvider is returned when the customer's billing provider has
// no payment integration implemented yet.
var ErrUnsupportedProvider = errors.New("payment provider not supported")

// ErrInvalidCredentials is returned when stored credentials are missing or
// cannot be decrypted / parsed.
var ErrInvalidCredentials = errors.New("payment credentials are invalid or incomplete")
