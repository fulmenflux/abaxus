// Package customers handles customer CRUD, billing credential management, and logo storage.
package customers

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// last4 returns the last 4 chars of s, masked with "****" prefix.
func last4(s string) string {
	if len(s) <= 4 {
		return s
	}
	return "****" + s[len(s)-4:]
}

// billingEnvFromCreds extracts the "env" field from raw credentials JSON.
func billingEnvFromCreds(raw json.RawMessage) string {
	var e struct {
		Env string `json:"env"`
	}
	if err := json.Unmarshal(raw, &e); err == nil && e.Env != "" {
		return e.Env
	}
	return "live"
}

// buildBillingConfigSummary returns a redacted credential summary safe for API responses.
func buildBillingConfigSummary(provider string, raw json.RawMessage) json.RawMessage {
	switch provider {
	case "stripe":
		var c domain.StripeCredentials
		if err := json.Unmarshal(raw, &c); err != nil {
			break
		}
		b, _ := json.Marshal(map[string]any{
			"provider":           "stripe",
			"env":                c.Env,
			"publishable_key":    c.PublishableKey,
			"secret_key_last4":   last4(c.SecretKey),
			"has_webhook_secret": c.WebhookSecret != "",
		})
		return b
	case "paddle":
		var c domain.PaddleCredentials
		if err := json.Unmarshal(raw, &c); err != nil {
			break
		}
		b, _ := json.Marshal(map[string]any{
			"provider":      "paddle",
			"env":           c.Env,
			"vendor_id":     c.VendorID,
			"api_key_last4": last4(c.APIKey),
		})
		return b
	case "paypal":
		var c domain.PayPalCredentials
		if err := json.Unmarshal(raw, &c); err != nil {
			break
		}
		b, _ := json.Marshal(map[string]any{
			"provider":            "paypal",
			"env":                 c.Env,
			"client_id":           c.ClientID,
			"client_secret_last4": last4(c.ClientSecret),
			"has_webhook_id":      c.WebhookID != "",
		})
		return b
	case "wise":
		var c domain.WiseCredentials
		if err := json.Unmarshal(raw, &c); err != nil {
			break
		}
		b, _ := json.Marshal(map[string]any{
			"provider":        "wise",
			"env":             c.Env,
			"profile_id":      c.ProfileID,
			"api_token_last4": last4(c.APIToken),
		})
		return b
	}
	return json.RawMessage(`{}`)
}

// validateBillingCredentials checks required fields per provider.
func validateBillingCredentials(b domain.BillingCredentialsInput) error {
	if len(b.Credentials) == 0 {
		return errors.New("billing credentials are required")
	}
	switch b.Provider {
	case "stripe":
		var c domain.StripeCredentials
		if err := json.Unmarshal(b.Credentials, &c); err != nil {
			return fmt.Errorf("invalid stripe credentials: %w", err)
		}
		if c.SecretKey == "" {
			return errors.New("stripe secret_key is required")
		}
	case "paddle":
		var c domain.PaddleCredentials
		if err := json.Unmarshal(b.Credentials, &c); err != nil {
			return fmt.Errorf("invalid paddle credentials: %w", err)
		}
		if c.APIKey == "" || c.VendorID == "" {
			return errors.New("paddle api_key and vendor_id are required")
		}
	case "paypal":
		var c domain.PayPalCredentials
		if err := json.Unmarshal(b.Credentials, &c); err != nil {
			return fmt.Errorf("invalid paypal credentials: %w", err)
		}
		if c.ClientID == "" || c.ClientSecret == "" {
			return errors.New("paypal client_id and client_secret are required")
		}
	case "wise":
		var c domain.WiseCredentials
		if err := json.Unmarshal(b.Credentials, &c); err != nil {
			return fmt.Errorf("invalid wise credentials: %w", err)
		}
		if c.APIToken == "" || c.ProfileID == "" {
			return errors.New("wise api_token and profile_id are required")
		}
	default:
		return fmt.Errorf("unsupported billing provider: %s", b.Provider)
	}
	return nil
}

// nullableString returns nil if s is empty, otherwise &s — for optional TEXT columns.
func nullableString(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// nullableInt returns nil if n is 0, otherwise &n — for optional INT columns.
func nullableInt(n int) *int {
	if n == 0 {
		return nil
	}
	return &n
}

// validateStatusTransition returns an error if the transition is not allowed.
// Allowed: active→inactive, active→suspended, suspended→active. inactive is terminal.
func validateStatusTransition(current, next string) error {
	switch current {
	case "active":
		if next == "inactive" || next == "suspended" {
			return nil
		}
	case "suspended":
		if next == "active" {
			return nil
		}
	}
	return fmt.Errorf("cannot transition status from %q to %q", current, next)
}
