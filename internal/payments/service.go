package payments

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/abaxus/abaxus-api/internal/projectctx"

	"github.com/abaxus/abaxus-api/internal/encryption"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
)

// Service resolves a payment Provider for a given customer and executes
// charges. It owns database lookups and decryption — concerns that apply
// regardless of provider — and delegates everything provider-specific to
// whatever Provider its ProvidersRegistry resolves. Service never imports or
// references a concrete provider type; adding a provider means writing its
// Factory (see registry.go) and registering it, with no change here.
type Service struct {
	db            *pgxpool.Pool
	encryptionKey string
	registry      *ProvidersRegistry
}

// NewService creates a Service. Inject it into any handler that needs to
// charge. Pass DefaultRegistry() for the built-in providers (stripe, adyen),
// or a custom registry (see RegisterBuiltins) to add your own.
func NewService(db *pgxpool.Pool, encryptionKey string, registry *ProvidersRegistry) *Service {
	return &Service{db: db, encryptionKey: encryptionKey, registry: registry}
}

// billingProviderFor reads which provider a customer is configured to use.
func (s *Service) billingProviderFor(ctx context.Context, customerID string) (string, error) {
	var providerName string
	err := s.db.QueryRow(ctx,
		`SELECT billing_provider FROM customers WHERE id = $1 AND ($2 = '' OR project_id = $2)`,
		customerID, projectctx.From(ctx)).
		Scan(&providerName)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("customer %q not found", customerID)
	}
	if err != nil {
		return "", err
	}
	return providerName, nil
}

// rawProviderSettings loads the global payment-processing settings row and
// returns the raw JSON blob for one provider's key, unparsed — parsing into
// a concrete credentials struct is each provider's own Factory's job.
func (s *Service) rawProviderSettings(ctx context.Context, providerName string) (json.RawMessage, error) {
	var settingsJSON []byte
	err := s.db.QueryRow(ctx,
		`SELECT settings FROM settings
		 WHERE section_name = 'integrations' AND page_name = 'payment_processing'`).
		Scan(&settingsJSON)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%w: payment processing settings not configured", ErrInvalidCredentials)
	}
	if err != nil {
		return nil, err
	}

	var all map[string]json.RawMessage
	if err := json.Unmarshal(settingsJSON, &all); err != nil {
		return nil, fmt.Errorf("%w: malformed payment settings JSON", ErrInvalidCredentials)
	}
	raw, ok := all[providerName]
	if !ok {
		return nil, fmt.Errorf("%w: %s not configured in payment settings", ErrInvalidCredentials, providerName)
	}
	return raw, nil
}

// ProviderFor resolves the Provider a customer is configured to use: which
// provider (from customers.billing_provider), that provider's raw settings
// (from the global integrations/payment_processing settings row), then
// builds it via the registry. This means rotating keys in Settings takes
// effect immediately for all customers without touching per-customer
// records, and Service itself never branches on provider name.
func (s *Service) ProviderFor(ctx context.Context, customerID string) (Provider, error) {
	providerName, err := s.billingProviderFor(ctx, customerID)
	if err != nil {
		return nil, err
	}
	rawSettings, err := s.rawProviderSettings(ctx, providerName)
	if err != nil {
		return nil, err
	}
	return s.registry.New(providerName, rawSettings)
}

// CreateSession starts a browser-side tokenisation session (e.g. Adyen's
// Web Drop-in) for a customer's configured provider. Returns
// ErrUnsupportedProvider if that provider doesn't implement SessionProvider.
func (s *Service) CreateSession(ctx context.Context, customerID, returnURL, currency string) (SessionResult, error) {
	provider, err := s.ProviderFor(ctx, customerID)
	if err != nil {
		return SessionResult{}, err
	}
	sp, ok := provider.(SessionProvider)
	if !ok {
		return SessionResult{}, fmt.Errorf("%w: %s does not support session-based tokenisation", ErrUnsupportedProvider, provider.Name())
	}
	return sp.CreateSession(ctx, SessionParams{CustomerID: customerID, ReturnURL: returnURL, Currency: currency})
}

// FetchStoredMethod retrieves the most recently stored payment method for a
// customer's configured provider. Call this after the browser-side session
// flow reports a successful authorisation. Returns ErrUnsupportedProvider if
// that provider doesn't implement SessionProvider.
func (s *Service) FetchStoredMethod(ctx context.Context, customerID string) (StoredMethod, error) {
	provider, err := s.ProviderFor(ctx, customerID)
	if err != nil {
		return StoredMethod{}, err
	}
	sp, ok := provider.(SessionProvider)
	if !ok {
		return StoredMethod{}, fmt.Errorf("%w: %s does not support stored payment methods", ErrUnsupportedProvider, provider.Name())
	}
	return sp.FetchStoredMethod(ctx, customerID)
}

// paymentCredentials holds the decrypted payment-method and provider-customer
// tokens for a single customer row.
type paymentCredentials struct {
	PMToken       string // provider payment method id, e.g. pm_xxx
	CustomerToken string // provider customer id, e.g. cus_xxx (may be empty)
}

// paymentCredentialsFor decrypts and returns the stored payment credentials for
// a customer. Prefers the default method; falls back to the oldest available.
// Returns ErrNoPaymentMethod if none exists.
func (s *Service) paymentCredentialsFor(ctx context.Context, customerID string) (paymentCredentials, error) {
	var pmEnc, custEnc *string
	err := s.db.QueryRow(ctx,
		`SELECT provider_payment_method_enc, provider_customer_id_enc FROM payment_methods
		 WHERE customer_id = $1 AND ($2 = '' OR project_id = $2)
		 ORDER BY is_default DESC, created_at ASC
		 LIMIT 1`, customerID, projectctx.From(ctx)).
		Scan(&pmEnc, &custEnc)
	if errors.Is(err, pgx.ErrNoRows) {
		return paymentCredentials{}, ErrNoPaymentMethod
	}
	if err != nil {
		return paymentCredentials{}, err
	}

	pmBytes, err := encryption.Decrypt(s.encryptionKey, *pmEnc)
	if err != nil {
		return paymentCredentials{}, fmt.Errorf("%w: pm decrypt failed: %v", ErrInvalidCredentials, err)
	}
	creds := paymentCredentials{PMToken: string(pmBytes)}

	if custEnc != nil && *custEnc != "" {
		custBytes, err := encryption.Decrypt(s.encryptionKey, *custEnc)
		if err != nil {
			return paymentCredentials{}, fmt.Errorf("%w: customer id decrypt failed: %v", ErrInvalidCredentials, err)
		}
		creds.CustomerToken = string(custBytes)
	}
	return creds, nil
}

// Charge is the primary entry point for handlers. It resolves the provider,
// loads the payment credentials, and executes the charge in one call.
func (s *Service) Charge(ctx context.Context, customerID string, amount decimal.Decimal, currency string) (ChargeResult, error) {
	provider, err := s.ProviderFor(ctx, customerID)
	if err != nil {
		return ChargeResult{}, err
	}

	creds, err := s.paymentCredentialsFor(ctx, customerID)
	if err != nil {
		return ChargeResult{}, err
	}

	return provider.Charge(ctx, ChargeParams{
		Token:         creds.PMToken,
		CustomerToken: creds.CustomerToken,
		Amount:        amount,
		Currency:      currency,
	})
}
