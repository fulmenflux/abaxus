// Package pricing implements the pricing calculation engine.
package pricing

import (
	"encoding/json"
	"fmt"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
)

// calculateCharge applies the pricing model to compute the amount for a single charge.
func calculateCharge(charge domain.Charge, usage decimal.Decimal) (domain.LineItem, error) {
	li := domain.LineItem{
		ChargeKey: charge.Key,
		TaxRate:   charge.TaxRate,
		MetricKey: charge.MetricKey,
		Model:     charge.Model,
		Quantity:  usage,
	}

	switch charge.Model {
	case "flat_fee":
		var props domain.FlatFeeProps
		if err := json.Unmarshal(charge.Properties, &props); err != nil {
			return li, fmt.Errorf("invalid flat_fee properties: %w", err)
		}
		li.Amount = props.Amount

	case "per_unit":
		var props domain.PerUnitProps
		if err := json.Unmarshal(charge.Properties, &props); err != nil {
			return li, fmt.Errorf("invalid per_unit properties: %w", err)
		}
		li.UnitAmount = props.UnitAmount
		li.Amount = usage.Mul(props.UnitAmount)

	case "tiered":
		var props domain.TieredProps
		if err := json.Unmarshal(charge.Properties, &props); err != nil {
			return li, fmt.Errorf("invalid tiered properties: %w", err)
		}
		amount, tiers := calculateTiered(usage, props.Tiers)
		li.Amount = amount
		li.Tiers = tiers

	case "volume":
		var props domain.VolumeProps
		if err := json.Unmarshal(charge.Properties, &props); err != nil {
			return li, fmt.Errorf("invalid volume properties: %w", err)
		}
		amount, unitAmount := calculateVolume(usage, props.Tiers)
		li.Amount = amount
		li.UnitAmount = unitAmount

	case "package":
		var props domain.PackageProps
		if err := json.Unmarshal(charge.Properties, &props); err != nil {
			return li, fmt.Errorf("invalid package properties: %w", err)
		}
		if props.PackageSize <= 0 {
			return li, fmt.Errorf("package_size must be > 0")
		}
		usageInt := usage.Ceil().IntPart()
		packages := (usageInt + props.PackageSize - 1) / props.PackageSize
		li.Amount = decimal.NewFromInt(packages).Mul(props.UnitAmount)

	default:
		return li, fmt.Errorf("unsupported pricing model: %s", charge.Model)
	}

	return li, nil
}

// calculateTiered prices each unit at the tier it falls in (graduated pricing).
func calculateTiered(usage decimal.Decimal, tiers []domain.Tier) (decimal.Decimal, []domain.TierBreakdown) {
	total := decimal.Zero
	remaining := usage
	var breakdowns []domain.TierBreakdown
	prevLimit := decimal.Zero

	for _, tier := range tiers {
		if remaining.LessThanOrEqual(decimal.Zero) {
			break
		}

		var tierCap decimal.Decimal
		if tier.UpTo != nil {
			tierCap = decimal.NewFromInt(*tier.UpTo).Sub(prevLimit)
		} else {
			tierCap = remaining
		}

		qty := decimal.Min(remaining, tierCap)
		tierAmount := qty.Mul(tier.UnitAmount).Add(tier.FlatAmount)
		total = total.Add(tierAmount)
		remaining = remaining.Sub(qty)

		breakdowns = append(breakdowns, domain.TierBreakdown{
			UpTo:       tier.UpTo,
			Quantity:   qty,
			UnitAmount: tier.UnitAmount,
			Amount:     tierAmount,
		})

		if tier.UpTo != nil {
			prevLimit = decimal.NewFromInt(*tier.UpTo)
		}
	}

	return total, breakdowns
}

// calculateVolume prices all units at the single tier that the total usage reaches.
func calculateVolume(usage decimal.Decimal, tiers []domain.Tier) (decimal.Decimal, decimal.Decimal) {
	var matched *domain.Tier
	for i := range tiers {
		t := &tiers[i]
		if t.UpTo == nil || usage.LessThanOrEqual(decimal.NewFromInt(*t.UpTo)) {
			matched = t
			break
		}
	}
	if matched == nil && len(tiers) > 0 {
		matched = &tiers[len(tiers)-1]
	}
	if matched == nil {
		return decimal.Zero, decimal.Zero
	}
	amount := usage.Mul(matched.UnitAmount).Add(matched.FlatAmount)
	return amount, matched.UnitAmount
}
