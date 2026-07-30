package payments

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
)

// worldpayProvider implements Provider using the Worldpay for Platforms REST
// API (docs.rest.paymentsapi.io, built on Payrix). That documentation site
// renders through client-side JS and could not be fetched programmatically
// for this change, so the endpoint path, header name, and response envelope
// below follow Payrix's publicly documented conventions rather than a
// verified page — confirm each against a live sandbox call before enabling
// this provider in production.
type worldpayProvider struct {
	apiKey     string
	merchantID string
	baseURL    string // e.g. https://test-api.payrix.com
}

var _ Provider = (*worldpayProvider)(nil)

// newWorldpayFromSettings is this provider's Factory (see registry.go). It
// owns parsing and validating domain.WorldpayCredentials — Service never
// sees this shape.
func newWorldpayFromSettings(rawSettings json.RawMessage) (Provider, error) {
	var creds domain.WorldpayCredentials
	if err := json.Unmarshal(rawSettings, &creds); err != nil || creds.APIKey == "" || creds.MerchantID == "" {
		return nil, fmt.Errorf("%w: worldpay api_key or merchant_id missing or invalid", ErrInvalidCredentials)
	}
	return newWorldpay(creds), nil
}

func newWorldpay(creds domain.WorldpayCredentials) *worldpayProvider {
	base := "https://test-api.payrix.com"
	if creds.Environment == "live" {
		base = "https://api.payrix.com"
	}
	return &worldpayProvider{
		apiKey:     creds.APIKey,
		merchantID: creds.MerchantID,
		baseURL:    base,
	}
}

func (p *worldpayProvider) Name() string { return "worldpay" }

func (p *worldpayProvider) Charge(_ context.Context, params ChargeParams) (ChargeResult, error) {
	amountMinorUnits := params.Amount.Mul(decimal.NewFromInt(100)).IntPart()

	body := map[string]any{
		"merchant": p.merchantID,
		"token":    params.Token,
		"total":    amountMinorUnits,
		"currency": strings.ToUpper(params.Currency),
	}
	if params.CustomerToken != "" {
		body["customer"] = params.CustomerToken
	}

	var resp struct {
		Response struct {
			Data []struct {
				ID     string `json:"id"`
				Status string `json:"status"`
			} `json:"data"`
		} `json:"response"`
	}
	if err := worldpayPost(p.apiKey, p.baseURL+"/txns", body, &resp); err != nil {
		return ChargeResult{}, fmt.Errorf("worldpay charge: %w", err)
	}
	if len(resp.Response.Data) == 0 {
		return ChargeResult{}, fmt.Errorf("worldpay charge: empty response data")
	}

	txn := resp.Response.Data[0]
	if strings.EqualFold(txn.Status, "declined") || strings.EqualFold(txn.Status, "failed") {
		return ChargeResult{}, fmt.Errorf("worldpay payment %s", strings.ToLower(txn.Status))
	}

	return ChargeResult{
		ProviderTransactionID: txn.ID,
		Provider:              "worldpay",
		Status:                strings.ToLower(txn.Status),
		Amount:                params.Amount,
		Currency:              params.Currency,
	}, nil
}

// worldpayPost mirrors adyenPost's shape: raw net/http POST, no SDK. Payrix
// wraps both success and error bodies in a {"response": {...}} envelope.
func worldpayPost(apiKey, url string, body any, out any) error {
	b, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return fmt.Errorf("new request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("APIKEY", apiKey)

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
			Response struct {
				Details []struct {
					Msg string `json:"msg"`
				} `json:"details"`
			} `json:"response"`
		}
		_ = json.Unmarshal(respBody, &apiErr)
		if len(apiErr.Response.Details) > 0 && apiErr.Response.Details[0].Msg != "" {
			return fmt.Errorf("HTTP %d: %s", resp.StatusCode, apiErr.Response.Details[0].Msg)
		}
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return json.Unmarshal(respBody, out)
}
