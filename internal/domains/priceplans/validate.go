package priceplans

import (
	"fmt"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/validation"
	"github.com/shopspring/decimal"
)

var validModels = map[string]bool{
	"per_unit": true, "tiered": true, "volume": true,
	"package": true, "flat_fee": true, "matrix": true, "custom_formula": true,
}

var validEntitlementTypes = map[string]bool{"boolean": true, "limit": true, "custom": true}

// Normalize applies defaults to plan and validates it. It is the single rule
// set for publishing a plan version, used by the REST handler and the manifest
// applier.
func Normalize(plan *domain.PricePlan) *validation.FieldError {
	if plan.ID == "" {
		return validation.Errorf("id", "id is required")
	}
	if plan.Version == "" {
		plan.Version = "1"
	}
	if plan.Currency == "" {
		plan.Currency = "USD"
	}
	for i, ch := range plan.Charges {
		if ch.Key == "" || ch.MetricKey == "" || ch.Model == "" {
			return validation.Errorf("charges", fmt.Sprintf("charges[%d]: key, metric_key, and model are required", i))
		}
		if ch.TaxRate != "" {
			if r, err := decimal.NewFromString(ch.TaxRate); err != nil || r.IsNegative() || r.GreaterThan(decimal.NewFromInt(100)) {
				return validation.Errorf("charges", fmt.Sprintf("charges[%d]: tax_rate must be a percent between 0 and 100", i))
			}
		}
		if !validModels[ch.Model] {
			return validation.Errorf("charges", fmt.Sprintf("charges[%d]: invalid model '%s'", i, ch.Model))
		}
	}
	for i, e := range plan.Entitlements {
		if e.FeatureKey == "" {
			return validation.Errorf("entitlements", fmt.Sprintf("entitlements[%d]: feature_key is required", i))
		}
		if !validEntitlementTypes[e.Type] {
			return validation.Errorf("entitlements", fmt.Sprintf("entitlements[%d]: type must be boolean, limit, or custom", i))
		}
		if len(e.Value) == 0 || string(e.Value) == "null" {
			return validation.Errorf("entitlements", fmt.Sprintf("entitlements[%d]: value is required", i))
		}
	}
	return nil
}
