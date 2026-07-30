package payments

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
)

// ── Provider implementation ───────────────────────────────────────────────────

// adyenProvider implements Provider and SessionProvider using the Adyen
// Checkout API. Each instance is scoped to one set of credentials.
type adyenProvider struct {
	apiKey           string
	merchantAccount  string
	checkoutBaseURL  string // e.g. https://checkout-test.adyen.com/v71
	recurringBaseURL string // e.g. https://pal-test.adyen.com/pal/servlet/Recurring/v68
	clientKey        string // browser-side key for the Drop-in, echoed back in SessionResult
	environment      string // "test" | "live"
}

var (
	_ Provider        = (*adyenProvider)(nil)
	_ SessionProvider = (*adyenProvider)(nil)
)

// newAdyenFromSettings is this provider's Factory (see registry.go). It owns
// parsing and validating domain.AdyenCredentials — Service never sees this
// shape.
func newAdyenFromSettings(rawSettings json.RawMessage) (Provider, error) {
	var creds domain.AdyenCredentials
	if err := json.Unmarshal(rawSettings, &creds); err != nil || creds.APIKey == "" {
		return nil, fmt.Errorf("%w: adyen api_key missing or invalid", ErrInvalidCredentials)
	}
	return newAdyen(creds), nil
}

func newAdyen(creds domain.AdyenCredentials) *adyenProvider {
	base := "https://checkout-test.adyen.com/v71"
	recurringBase := "https://pal-test.adyen.com/pal/servlet/Recurring/v68"
	if creds.Environment == "live" {
		recurringBase = "https://pal-live.adyen.com/pal/servlet/Recurring/v68"
		if creds.LiveURLPrefix != "" {
			base = fmt.Sprintf("https://%s-checkout-live.adyenpayments.com/checkout/v71", creds.LiveURLPrefix)
		}
	}
	return &adyenProvider{
		apiKey:           creds.APIKey,
		merchantAccount:  creds.MerchantAccount,
		checkoutBaseURL:  base,
		recurringBaseURL: recurringBase,
		clientKey:        creds.ClientKey,
		environment:      creds.Environment,
	}
}

func (p *adyenProvider) Name() string { return "adyen" }

func (p *adyenProvider) Charge(_ context.Context, params ChargeParams) (ChargeResult, error) {
	amountMinorUnits := params.Amount.Mul(decimal.NewFromInt(100)).IntPart()

	ref := "abx_" + params.Token
	if len(ref) > 80 {
		ref = ref[:80]
	}

	body := map[string]any{
		"merchantAccount": p.merchantAccount,
		"amount": map[string]any{
			"currency": strings.ToUpper(params.Currency),
			"value":    amountMinorUnits,
		},
		"reference": ref,
		"paymentMethod": map[string]any{
			"type":                  "scheme",
			"storedPaymentMethodId": params.Token,
		},
		"shopperInteraction":       "ContAuth",
		"recurringProcessingModel": "Subscription",
	}
	if params.CustomerToken != "" {
		body["shopperReference"] = params.CustomerToken
	}

	var resp struct {
		PspReference  string `json:"pspReference"`
		ResultCode    string `json:"resultCode"`
		RefusalReason string `json:"refusalReason,omitempty"`
	}
	if err := adyenPost(p.apiKey, p.checkoutBaseURL+"/payments", body, &resp); err != nil {
		return ChargeResult{}, fmt.Errorf("adyen charge: %w", err)
	}
	if resp.ResultCode != "Authorised" {
		return ChargeResult{}, fmt.Errorf("adyen payment declined: %s", resp.RefusalReason)
	}
	return ChargeResult{
		ProviderTransactionID: resp.PspReference,
		Provider:              "adyen",
		Status:                strings.ToLower(resp.ResultCode),
		Amount:                params.Amount,
		Currency:              params.Currency,
	}, nil
}

// ── SessionProvider implementation (Drop-in tokenisation) ────────────────────
//
// CreateSession and FetchStoredMethod together implement SessionProvider
// (see provider.go). Adyen is currently the only provider whose tokenisation
// flow needs a browser-side session step — a future provider that doesn't
// need one (e.g. Stripe's client-side-attached PaymentMethod flow) simply
// doesn't implement this interface.

// CreateSession calls Adyen's /sessions endpoint to create a zero-auth
// card-storage session. The browser Drop-in uses the returned session to
// tokenise a card without raw card data hitting our servers.
func (p *adyenProvider) CreateSession(_ context.Context, params SessionParams) (SessionResult, error) {
	currency := params.Currency
	if currency == "" {
		currency = "USD"
	}

	body := map[string]any{
		"merchantAccount":          p.merchantAccount,
		"amount":                   map[string]any{"currency": strings.ToUpper(currency), "value": 0},
		"reference":                "setup_" + params.CustomerID,
		"returnUrl":                params.ReturnURL,
		"shopperReference":         params.CustomerID,
		"storePaymentMethodMode":   "enabled",
		"recurringProcessingModel": "Subscription",
		"channel":                  "Web",
	}

	var resp struct {
		ID          string `json:"id"`
		SessionData string `json:"sessionData"`
	}
	if err := adyenPost(p.apiKey, p.checkoutBaseURL+"/sessions", body, &resp); err != nil {
		return SessionResult{}, fmt.Errorf("adyen create session: %w", err)
	}
	if resp.ID == "" {
		return SessionResult{}, fmt.Errorf("adyen create session: empty session id in response")
	}
	return SessionResult{
		SessionID:   resp.ID,
		SessionData: resp.SessionData,
		ClientKey:   p.clientKey,
		Environment: p.environment,
	}, nil
}

// FetchStoredMethod calls Adyen's listRecurringDetails endpoint and returns
// the most recently created stored card for the given shopper reference.
func (p *adyenProvider) FetchStoredMethod(_ context.Context, shopperReference string) (StoredMethod, error) {
	body := map[string]any{
		"merchantAccount":  p.merchantAccount,
		"shopperReference": shopperReference,
		"recurring":        map[string]any{"contract": "RECURRING"},
	}

	var resp struct {
		Details []struct {
			RecurringDetail struct {
				RecurringDetailReference string `json:"recurringDetailReference"`
				Variant                  string `json:"variant"`
				PaymentMethodVariant     string `json:"paymentMethodVariant"`
				CreationDate             string `json:"creationDate"`
				Card                     struct {
					Number      string `json:"number"` // last 4 digits (masked)
					ExpiryMonth string `json:"expiryMonth"`
					ExpiryYear  string `json:"expiryYear"`
				} `json:"card"`
			} `json:"recurringDetail"`
		} `json:"details"`
	}
	if err := adyenPost(p.apiKey, p.recurringBaseURL+"/listRecurringDetails", body, &resp); err != nil {
		return StoredMethod{}, fmt.Errorf("adyen list stored methods: %w", err)
	}
	if len(resp.Details) == 0 {
		return StoredMethod{}, fmt.Errorf("adyen: no stored payment methods found for shopper %q", shopperReference)
	}

	// Sort by creationDate descending; take the most recently stored method.
	sort.Slice(resp.Details, func(i, j int) bool {
		ti, _ := time.Parse(time.RFC3339, resp.Details[i].RecurringDetail.CreationDate)
		tj, _ := time.Parse(time.RFC3339, resp.Details[j].RecurringDetail.CreationDate)
		return ti.After(tj)
	})

	d := resp.Details[0].RecurringDetail
	brand := d.PaymentMethodVariant
	if brand == "" {
		brand = d.Variant
	}

	var expMonth, expYear int
	_, _ = fmt.Sscanf(d.Card.ExpiryMonth, "%d", &expMonth)
	_, _ = fmt.Sscanf(d.Card.ExpiryYear, "%d", &expYear)

	return StoredMethod{
		ProviderMethodReference: d.RecurringDetailReference,
		Brand:                   brand,
		Last4:                   d.Card.Number,
		ExpiryMonth:             expMonth,
		ExpiryYear:              expYear,
	}, nil
}

// ── Low-level HTTP helper ─────────────────────────────────────────────────────

func adyenPost(apiKey, url string, body any, out any) error {
	b, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return fmt.Errorf("new request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", apiKey)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("do request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	if resp.StatusCode >= 400 {
		var apiErr struct {
			Message   string `json:"message"`
			ErrorCode string `json:"errorCode"`
		}
		_ = json.Unmarshal(respBody, &apiErr)
		if apiErr.Message != "" {
			return fmt.Errorf("HTTP %d: %s", resp.StatusCode, apiErr.Message)
		}
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return json.Unmarshal(respBody, out)
}
