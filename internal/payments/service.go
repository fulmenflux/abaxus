package payments

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/encryption"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
)

// Service resolves a payment Provider for a given customer and executes charges.
// It owns all database lookups and decryption logic so that individual handlers
// stay free of payment-specific concerns.
type Service struct {
	db            *pgxpool.Pool
	encryptionKey string
}

// NewService creates a Service. Inject it into any handler that needs to charge.
func NewService(db *pgxpool.Pool, encryptionKey string) *Service {
	return &Service{db: db, encryptionKey: encryptionKey}
}

// ProviderFor reads the customer's billing_provider, then loads the matching
// credentials from the global payment-processing settings (integrations /
// payment_processing). This means rotating keys in Settings takes effect
// immediately for all customers without touching per-customer records.
func (s *Service) ProviderFor(ctx context.Context, customerID string) (Provider, error) {
	// 1. Resolve which provider this customer uses.
	var providerName string
	err := s.db.QueryRow(ctx,
		`SELECT billing_provider FROM customers WHERE id = $1`, customerID).
		Scan(&providerName)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("customer %q not found", customerID)
	}
	if err != nil {
		return nil, err
	}

	// 2. Load the global payment-processing settings row.
	var settingsJSON []byte
	err = s.db.QueryRow(ctx,
		`SELECT settings FROM settings
		 WHERE section_name = 'integrations' AND page_name = 'payment_processing'`).
		Scan(&settingsJSON)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%w: payment processing settings not configured", ErrInvalidCredentials)
	}
	if err != nil {
		return nil, err
	}

	// 3. Parse the top-level map — keys are provider names, values are cred objects.
	var allSettings map[string]json.RawMessage
	if err := json.Unmarshal(settingsJSON, &allSettings); err != nil {
		return nil, fmt.Errorf("%w: malformed payment settings JSON", ErrInvalidCredentials)
	}

	// 4. Extract and validate the matching provider credentials.
	switch providerName {
	case "stripe":
		raw, ok := allSettings["stripe"]
		if !ok {
			return nil, fmt.Errorf("%w: stripe not configured in payment settings", ErrInvalidCredentials)
		}
		var creds domain.StripeCredentials
		if err := json.Unmarshal(raw, &creds); err != nil || creds.SecretKey == "" {
			return nil, fmt.Errorf("%w: stripe secret_key missing or invalid", ErrInvalidCredentials)
		}
		return newStripe(creds.SecretKey), nil

	default:
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedProvider, providerName)
	}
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
		 WHERE customer_id = $1
		 ORDER BY is_default DESC, created_at ASC
		 LIMIT 1`, customerID).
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
