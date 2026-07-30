package payments

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/encryption"
	"github.com/abaxus/abaxus-api/internal/migrations"
	"github.com/abaxus/abaxus-api/internal/pgdb"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

const testEncryptionKey = "0000000000000000000000000000000000000000000000000000000000000001"

// setupPaymentsTestDB starts a real Postgres container and runs the full
// migration script — Service does raw SQL against customers/settings/
// payment_methods, so a real schema is the only faithful way to test it.
func setupPaymentsTestDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()

	pgCtr, err := postgres.RunContainer(ctx,
		testcontainers.WithImage("postgres:16-alpine"),
		postgres.WithDatabase("abaxus_payments_test"),
		postgres.WithUsername("abaxus"),
		postgres.WithPassword("abaxus"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).WithStartupTimeout(60*time.Second),
		),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pgCtr.Terminate(context.Background()) })

	connStr, err := pgCtr.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)

	pool, err := pgdb.New(ctx, connStr, pgdb.PoolOptions{MaxConns: 5, MinConns: 1})
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	require.NoError(t, migrations.Run(ctx, pool))
	return pool
}

func seedCustomer(t *testing.T, pool *pgxpool.Pool, id, billingProvider string) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`INSERT INTO customers (id, name, billing_provider) VALUES ($1, $2, $3)`,
		id, "Test Customer "+id, billingProvider)
	require.NoError(t, err)
}

func seedPaymentProcessingSettings(t *testing.T, pool *pgxpool.Pool, settings map[string]any) {
	t.Helper()
	raw, err := json.Marshal(settings)
	require.NoError(t, err)
	_, err = pool.Exec(context.Background(),
		`INSERT INTO settings (section_name, page_name, settings)
		 VALUES ('integrations', 'payment_processing', $1)
		 ON CONFLICT (section_name, page_name) DO UPDATE SET settings = $1`, raw)
	require.NoError(t, err)
}

func seedPaymentMethod(t *testing.T, pool *pgxpool.Pool, customerID, pmToken, custToken string, isDefault bool) {
	t.Helper()
	pmEnc, err := encryption.Encrypt(testEncryptionKey, []byte(pmToken))
	require.NoError(t, err)

	var custEnc *string
	if custToken != "" {
		enc, err := encryption.Encrypt(testEncryptionKey, []byte(custToken))
		require.NoError(t, err)
		custEnc = &enc
	}

	_, err = pool.Exec(context.Background(),
		`INSERT INTO payment_methods
		 (id, customer_id, provider, provider_payment_method_enc, provider_customer_id_enc, type, is_default)
		 VALUES ($1, $2, $3, $4, $5, 'card', $6)`,
		"pm_row_"+pmToken, customerID, "test", pmEnc, custEnc, isDefault)
	require.NoError(t, err)
}

func TestService_ProviderFor_ResolvesRegisteredProvider(t *testing.T) {
	pool := setupPaymentsTestDB(t)
	seedCustomer(t, pool, "cust_stripe_1", "stripe")
	seedPaymentProcessingSettings(t, pool, map[string]any{
		"stripe": map[string]any{"secret_key": "sk_test_abc"},
	})

	svc := NewService(pool, testEncryptionKey, DefaultRegistry())
	provider, err := svc.ProviderFor(context.Background(), "cust_stripe_1")
	require.NoError(t, err)
	require.Equal(t, "stripe", provider.Name())
}

func TestService_ProviderFor_CustomerNotFound(t *testing.T) {
	pool := setupPaymentsTestDB(t)
	svc := NewService(pool, testEncryptionKey, DefaultRegistry())

	_, err := svc.ProviderFor(context.Background(), "does_not_exist")
	require.Error(t, err)
	require.Contains(t, err.Error(), "not found")
}

func TestService_ProviderFor_SettingsNotConfigured(t *testing.T) {
	pool := setupPaymentsTestDB(t)
	seedCustomer(t, pool, "cust_no_settings", "stripe")

	svc := NewService(pool, testEncryptionKey, DefaultRegistry())
	_, err := svc.ProviderFor(context.Background(), "cust_no_settings")
	require.ErrorIs(t, err, ErrInvalidCredentials)
}

func TestService_ProviderFor_ProviderNotConfiguredInSettings(t *testing.T) {
	pool := setupPaymentsTestDB(t)
	seedCustomer(t, pool, "cust_adyen_missing", "adyen")
	seedPaymentProcessingSettings(t, pool, map[string]any{
		"stripe": map[string]any{"secret_key": "sk_test_abc"},
	})

	svc := NewService(pool, testEncryptionKey, DefaultRegistry())
	_, err := svc.ProviderFor(context.Background(), "cust_adyen_missing")
	require.ErrorIs(t, err, ErrInvalidCredentials)
}

func TestService_ProviderFor_UnsupportedProvider(t *testing.T) {
	pool := setupPaymentsTestDB(t)
	seedCustomer(t, pool, "cust_unknown", "some_unregistered_provider")
	seedPaymentProcessingSettings(t, pool, map[string]any{
		"some_unregistered_provider": map[string]any{"foo": "bar"},
	})

	svc := NewService(pool, testEncryptionKey, DefaultRegistry())
	_, err := svc.ProviderFor(context.Background(), "cust_unknown")
	require.ErrorIs(t, err, ErrUnsupportedProvider)
}

func TestService_ProviderFor_InvalidCredentialShape(t *testing.T) {
	pool := setupPaymentsTestDB(t)
	seedCustomer(t, pool, "cust_bad_creds", "stripe")
	seedPaymentProcessingSettings(t, pool, map[string]any{
		"stripe": map[string]any{"publishable_key": "pk_test_x"}, // missing secret_key
	})

	svc := NewService(pool, testEncryptionKey, DefaultRegistry())
	_, err := svc.ProviderFor(context.Background(), "cust_bad_creds")
	require.ErrorIs(t, err, ErrInvalidCredentials)
}

func TestService_Charge_NoPaymentMethod(t *testing.T) {
	pool := setupPaymentsTestDB(t)
	seedCustomer(t, pool, "cust_no_pm", "stripe")
	seedPaymentProcessingSettings(t, pool, map[string]any{
		"stripe": map[string]any{"secret_key": "sk_test_abc"},
	})

	svc := NewService(pool, testEncryptionKey, DefaultRegistry())
	_, err := svc.Charge(context.Background(), "cust_no_pm", decimal.NewFromInt(10), "USD")
	require.ErrorIs(t, err, ErrNoPaymentMethod)
}

func TestService_Charge_DispatchesToRegisteredProviderWithDecryptedTokens(t *testing.T) {
	pool := setupPaymentsTestDB(t)
	seedCustomer(t, pool, "cust_fake", "fake")
	seedPaymentProcessingSettings(t, pool, map[string]any{
		"fake": map[string]any{},
	})
	seedPaymentMethod(t, pool, "cust_fake", "pm_fake_token", "cus_fake_token", true)

	var gotParams ChargeParams
	registry := NewProvidersRegistry()
	registry.Register("fake", func(json.RawMessage) (Provider, error) {
		return &recordingProvider{
			name: "fake",
			charge: func(_ context.Context, params ChargeParams) (ChargeResult, error) {
				gotParams = params
				return ChargeResult{Provider: "fake", ProviderTransactionID: "txn_1", Amount: params.Amount, Currency: params.Currency, Status: "succeeded"}, nil
			},
		}, nil
	})

	svc := NewService(pool, testEncryptionKey, registry)
	result, err := svc.Charge(context.Background(), "cust_fake", decimal.NewFromInt(25), "EUR")
	require.NoError(t, err)
	require.Equal(t, "fake", result.Provider)
	require.Equal(t, "txn_1", result.ProviderTransactionID)
	require.Equal(t, "EUR", result.Currency)

	// The tokens Service handed to the provider must be the decrypted
	// plaintext, not the encrypted column values.
	require.Equal(t, "pm_fake_token", gotParams.Token)
	require.Equal(t, "cus_fake_token", gotParams.CustomerToken)
}

func TestService_Charge_PrefersDefaultPaymentMethod(t *testing.T) {
	pool := setupPaymentsTestDB(t)
	seedCustomer(t, pool, "cust_multi_pm", "fake")
	seedPaymentProcessingSettings(t, pool, map[string]any{"fake": map[string]any{}})
	seedPaymentMethod(t, pool, "cust_multi_pm", "pm_not_default", "", false)
	seedPaymentMethod(t, pool, "cust_multi_pm", "pm_is_default", "", true)

	var gotToken string
	registry := NewProvidersRegistry()
	registry.Register("fake", func(json.RawMessage) (Provider, error) {
		return &recordingProvider{
			name: "fake",
			charge: func(_ context.Context, params ChargeParams) (ChargeResult, error) {
				gotToken = params.Token
				return ChargeResult{Provider: "fake"}, nil
			},
		}, nil
	})

	svc := NewService(pool, testEncryptionKey, registry)
	_, err := svc.Charge(context.Background(), "cust_multi_pm", decimal.NewFromInt(1), "USD")
	require.NoError(t, err)
	require.Equal(t, "pm_is_default", gotToken)
}

func TestService_CreateSession_UnsupportedByNonSessionProvider(t *testing.T) {
	pool := setupPaymentsTestDB(t)
	seedCustomer(t, pool, "cust_stripe_session", "stripe")
	seedPaymentProcessingSettings(t, pool, map[string]any{
		"stripe": map[string]any{"secret_key": "sk_test_abc"},
	})

	svc := NewService(pool, testEncryptionKey, DefaultRegistry())
	_, err := svc.CreateSession(context.Background(), "cust_stripe_session", "https://example.com/return", "USD")
	require.ErrorIs(t, err, ErrUnsupportedProvider)
	require.Contains(t, err.Error(), "does not support session")
}

func TestService_FetchStoredMethod_UnsupportedByNonSessionProvider(t *testing.T) {
	pool := setupPaymentsTestDB(t)
	seedCustomer(t, pool, "cust_stripe_stored", "stripe")
	seedPaymentProcessingSettings(t, pool, map[string]any{
		"stripe": map[string]any{"secret_key": "sk_test_abc"},
	})

	svc := NewService(pool, testEncryptionKey, DefaultRegistry())
	_, err := svc.FetchStoredMethod(context.Background(), "cust_stripe_stored")
	require.ErrorIs(t, err, ErrUnsupportedProvider)
	require.Contains(t, err.Error(), "does not support stored payment methods")
}

// recordingProvider is a test double that captures the ChargeParams it
// receives, so tests can assert on exactly what Service passed through
// (decrypted tokens, amount, currency) without depending on a real provider.
type recordingProvider struct {
	name   string
	charge func(ctx context.Context, params ChargeParams) (ChargeResult, error)
}

func (p *recordingProvider) Name() string { return p.name }
func (p *recordingProvider) Charge(ctx context.Context, params ChargeParams) (ChargeResult, error) {
	return p.charge(ctx, params)
}
