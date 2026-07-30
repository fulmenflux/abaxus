package payments

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
	stripe "github.com/stripe/stripe-go/v76"
	"github.com/stripe/stripe-go/v76/client"
)

// newStripeFromSettings is this provider's Factory (see registry.go). It owns
// parsing and validating domain.StripeCredentials — Service never sees this
// shape.
func newStripeFromSettings(rawSettings json.RawMessage) (Provider, error) {
	var creds domain.StripeCredentials
	if err := json.Unmarshal(rawSettings, &creds); err != nil || creds.SecretKey == "" {
		return nil, fmt.Errorf("%w: stripe secret_key missing or invalid", ErrInvalidCredentials)
	}
	return newStripe(creds.SecretKey), nil
}

// stripeProvider implements Provider using the Stripe Payments API.
// Each instance wraps its own stripe client so the secret key never touches
// the global stripe.Key — safe to use across concurrent goroutines.
type stripeProvider struct {
	sc *client.API
}

func newStripe(secretKey string) Provider {
	return &stripeProvider{sc: client.New(secretKey, nil)}
}

func (p *stripeProvider) Name() string { return "stripe" }

func (p *stripeProvider) Charge(_ context.Context, params ChargeParams) (ChargeResult, error) {
	// Stripe requires amount in the smallest currency unit (cents for USD).
	amountCents := params.Amount.Mul(decimal.NewFromInt(100)).IntPart()

	piParams := &stripe.PaymentIntentParams{
		Amount:             stripe.Int64(amountCents),
		Currency:           stripe.String(strings.ToLower(params.Currency)),
		PaymentMethod:      stripe.String(params.Token),
		Confirm:            stripe.Bool(true),
		OffSession:         stripe.Bool(true),
		ConfirmationMethod: stripe.String(string(stripe.PaymentIntentConfirmationMethodAutomatic)),
	}
	// Attaching the Customer allows Stripe to reuse the PaymentMethod across
	// multiple PaymentIntents (required after first use).
	if params.CustomerToken != "" {
		piParams.Customer = stripe.String(params.CustomerToken)
	}

	pi, err := p.sc.PaymentIntents.New(piParams)
	if err != nil {
		return ChargeResult{}, err
	}

	return ChargeResult{
		ProviderTransactionID: pi.ID,
		Provider:              "stripe",
		Status:                string(pi.Status),
		Amount:                params.Amount,
		Currency:              params.Currency,
	}, nil
}
