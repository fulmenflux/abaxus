// Package entitlements resolves customer access rights derived from their
// active subscriptions' price plan entitlement definitions.
package entitlements

import (
	"encoding/json"
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// Handler serves GET /v1/entitlements and GET /v1/entitlements/check.
type Handler struct {
	repo EntitlementRepository
	log  zerolog.Logger
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{repo: NewPostgresRepository(app.DB), log: app.Log}
}

// Resolve handles GET /v1/entitlements?customer_id=
func (h *Handler) Resolve(c *fiber.Ctx) error {
	customerID := c.Query("customer_id")
	if customerID == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"customer_id is required", "customer_id")
	}

	ctx := c.UserContext()

	subs, err := h.repo.ListActiveSubscriptions(ctx, customerID)
	if err != nil {
		h.log.Error().Err(err).Msg("load active subscriptions")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	planKeys := make([]PlanKey, len(subs))
	sources := make([]string, len(subs))
	for i, s := range subs {
		planKeys[i] = PlanKey{PlanID: s.PlanID, PlanVersion: s.PlanVersion}
		sources[i] = s.ID
	}

	defs, err := h.repo.ListDefinitionsForPlans(ctx, planKeys)
	if err != nil {
		h.log.Error().Err(err).Msg("load entitlement definitions")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	merged := mergeDefinitions(defs)

	for i := range merged {
		if merged[i].Type == "limit" && merged[i].MetricKey != "" {
			usage, err := h.repo.SumCurrentUsage(ctx, customerID, merged[i].MetricKey)
			if err == nil {
				merged[i].CurrentUsage = &usage
				if limit := jsonFloat(merged[i].Value); limit != nil {
					rem := *limit - usage
					merged[i].Remaining = &rem
					merged[i].Exceeded = usage > *limit
				}
			}
		}
	}

	return apperr.WriteJSON(c, fiber.StatusOK, domain.EntitlementsResponse{
		CustomerID:   customerID,
		ResolvedAt:   time.Now().UTC(),
		Sources:      sources,
		Entitlements: merged,
	})
}

// Check handles GET /v1/entitlements/check?customer_id=&feature_key=
func (h *Handler) Check(c *fiber.Ctx) error {
	customerID := c.Query("customer_id")
	featureKey := c.Query("feature_key")
	if customerID == "" || featureKey == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"customer_id and feature_key are required", "")
	}

	ctx := c.UserContext()

	subs, err := h.repo.ListActiveSubscriptions(ctx, customerID)
	if err != nil {
		h.log.Error().Err(err).Msg("load active subscriptions")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	planKeys := make([]PlanKey, len(subs))
	for i, s := range subs {
		planKeys[i] = PlanKey{PlanID: s.PlanID, PlanVersion: s.PlanVersion}
	}

	defs, err := h.repo.ListDefinitionsForPlans(ctx, planKeys)
	if err != nil {
		h.log.Error().Err(err).Msg("load entitlement definitions")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	merged := mergeDefinitions(defs)

	for _, e := range merged {
		if e.FeatureKey != featureKey {
			continue
		}
		resp := domain.EntitlementCheckResponse{
			CustomerID: customerID,
			FeatureKey: featureKey,
			Granted:    e.Granted,
			Type:       e.Type,
			Value:      e.Value,
			MetricKey:  e.MetricKey,
			Exceeded:   e.Exceeded,
		}
		if e.Type == "limit" && e.MetricKey != "" {
			usage, err := h.repo.SumCurrentUsage(ctx, customerID, e.MetricKey)
			if err == nil {
				resp.CurrentUsage = &usage
				if limit := jsonFloat(e.Value); limit != nil {
					rem := *limit - usage
					resp.Remaining = &rem
					resp.Exceeded = usage > *limit
				}
			}
		}
		return apperr.WriteJSON(c, fiber.StatusOK, resp)
	}

	return apperr.WriteJSON(c, fiber.StatusOK, domain.EntitlementCheckResponse{
		CustomerID: customerID,
		FeatureKey: featureKey,
		Granted:    false,
	})
}

// ── Merge logic ───────────────────────────────────────────────────────────────

func mergeDefinitions(defs []domain.EntitlementDefinition) []domain.ResolvedEntitlement {
	type accumulator struct {
		displayName string
		entType     string
		metricKey   string
		boolVal     bool
		limitSum    float64
		customRaw   json.RawMessage
		customVer   string
	}

	acc := make(map[string]*accumulator)
	order := make([]string, 0)

	for _, d := range defs {
		a, exists := acc[d.FeatureKey]
		if !exists {
			a = &accumulator{
				displayName: d.DisplayName,
				entType:     d.Type,
				metricKey:   d.MetricKey,
			}
			acc[d.FeatureKey] = a
			order = append(order, d.FeatureKey)
		}
		switch d.Type {
		case "boolean":
			var v bool
			_ = json.Unmarshal(d.Value, &v)
			a.boolVal = a.boolVal || v
		case "limit":
			if f := jsonFloat(d.Value); f != nil {
				a.limitSum += *f
			}
		case "custom":
			if d.PlanVersion > a.customVer {
				a.customRaw = d.Value
				a.customVer = d.PlanVersion
			}
		}
	}

	result := make([]domain.ResolvedEntitlement, 0, len(order))
	for _, key := range order {
		a := acc[key]
		var (
			granted bool
			raw     json.RawMessage
		)
		switch a.entType {
		case "boolean":
			granted = a.boolVal
			raw, _ = json.Marshal(a.boolVal)
		case "limit":
			granted = true
			raw, _ = json.Marshal(a.limitSum)
		case "custom":
			granted = a.customRaw != nil
			raw = a.customRaw
		}
		result = append(result, domain.ResolvedEntitlement{
			FeatureKey:  key,
			DisplayName: a.displayName,
			Type:        a.entType,
			Granted:     granted,
			Value:       raw,
			MetricKey:   a.metricKey,
		})
	}
	return result
}

func jsonFloat(raw json.RawMessage) *float64 {
	var f float64
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil
	}
	return &f
}
