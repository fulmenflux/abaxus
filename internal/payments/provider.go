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

// SessionParams is the input to SessionProvider.CreateSession.
type SessionParams struct {
	// CustomerID is Abaxus's own customer ID, used as the provider-side
	// shopper/customer reference so a stored payment method can be
	// associated with this customer later.
	CustomerID string
	ReturnURL  string
	Currency   string
}

// SessionResult is returned by SessionProvider.CreateSession — enough for a
// browser-side SDK (e.g. Adyen's Web Drop-in) to complete tokenisation
// without raw card data ever reaching this server.
type SessionResult struct {
	SessionID   string `json:"session_id"`
	SessionData string `json:"session_data"`
	ClientKey   string `json:"client_key"`
	Environment string `json:"environment"`
}

// StoredMethod is returned by SessionProvider.FetchStoredMethod — the
// display-safe details of a payment method the provider tokenised and
// stored on the provider's side.
type StoredMethod struct {
	// ProviderMethodReference is the provider's own ID for the stored method
	// (e.g. Adyen's recurringDetailReference), used as the token in later
	// ChargeParams.Token.
	ProviderMethodReference string
	Brand                   string // e.g. "visa", "mc"
	Last4                   string
	ExpiryMonth             int
	ExpiryYear              int
}

// SessionProvider is an optional capability: providers whose tokenisation
// flow is a browser-side session (Adyen's Drop-in) implement it in addition
// to Provider. Providers that tokenise a different way (e.g. Stripe's
// PaymentMethod attached client-side, no session step) simply don't
// implement this interface — callers type-assert and treat its absence as
// "not supported by this provider", not an error in the provider itself.
type SessionProvider interface {
	Provider
	CreateSession(ctx context.Context, params SessionParams) (SessionResult, error)
	FetchStoredMethod(ctx context.Context, shopperReference string) (StoredMethod, error)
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
