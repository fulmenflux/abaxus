// Package priceplans handles price plan creation, listing, and version history.
package priceplans

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// Handler serves /v1/price-plans endpoints.
type Handler struct {
	repo  PricePlanRepository
	log   zerolog.Logger
	audit *audit.Writer
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{repo: NewPostgresRepository(app.DB), log: app.Log, audit: app.Audit}
}

// Create handles POST /v1/price-plans.
func (h *Handler) Create(c *fiber.Ctx) error {
	body := c.Body()
	var plan domain.PricePlan
	if err := json.Unmarshal(body, &plan); err != nil {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "Invalid JSON", "")
	}
	if plan.ID == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "id is required", "id")
	}
	if plan.Version == "" {
		plan.Version = "1"
	}
	if plan.Currency == "" {
		plan.Currency = "USD"
	}

	validModels := map[string]bool{
		"per_unit": true, "tiered": true, "volume": true,
		"package": true, "flat_fee": true, "matrix": true, "custom_formula": true,
	}
	for i, ch := range plan.Charges {
		if ch.Key == "" || ch.MetricKey == "" || ch.Model == "" {
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
				fmt.Sprintf("charges[%d]: key, metric_key, and model are required", i), "charges")
		}
		if !validModels[ch.Model] {
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
				fmt.Sprintf("charges[%d]: invalid model '%s'", i, ch.Model), "charges")
		}
	}

	validTypes := map[string]bool{"boolean": true, "limit": true, "custom": true}
	for i, e := range plan.Entitlements {
		if e.FeatureKey == "" {
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
				fmt.Sprintf("entitlements[%d]: feature_key is required", i), "entitlements")
		}
		if !validTypes[e.Type] {
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
				fmt.Sprintf("entitlements[%d]: type must be boolean, limit, or custom", i), "entitlements")
		}
		if len(e.Value) == 0 || string(e.Value) == "null" {
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
				fmt.Sprintf("entitlements[%d]: value is required", i), "entitlements")
		}
	}

	if err := h.repo.Insert(c.UserContext(), plan, body); err != nil {
		if isUniqueViolation(err) {
			return apperr.WriteError(c, fiber.StatusConflict, "CONFLICT",
				"Plan with this id and version already exists", "id")
		}
		h.log.Error().Err(err).Msg("insert price plan")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	plan.CreatedAt = time.Now().UTC()
	h.audit.Log("price_plan.version_published", "price_plan", plan.ID, map[string]any{
		"version":  plan.Version,
		"currency": plan.Currency,
	})
	return apperr.WriteJSON(c, fiber.StatusCreated, plan)
}

// List handles GET /v1/price-plans — returns latest version of each plan.
func (h *Handler) List(c *fiber.Ctx) error {
	plans, err := h.repo.ListLatest(c.UserContext())
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	if plans == nil {
		plans = []domain.PricePlan{}
	}
	return apperr.WriteJSON(c, fiber.StatusOK,
		domain.CursorPage[domain.PricePlan]{Data: plans, HasMore: false})
}

// GetVersions handles GET /v1/price-plans/:id/versions.
func (h *Handler) GetVersions(c *fiber.Ctx) error {
	versions, err := h.repo.ListVersions(c.UserContext(), c.Params("id"))
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	if len(versions) == 0 {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Plan not found", "id")
	}
	return apperr.WriteJSON(c, fiber.StatusOK,
		domain.CursorPage[domain.PricePlan]{Data: versions, HasMore: false})
}

// Deprecate handles POST /v1/price-plans/:id/deprecate.
func (h *Handler) Deprecate(c *fiber.Ctx) error {
	planID := c.Params("id")
	var input domain.DeprecatePlanInput
	if err := json.NewDecoder(strings.NewReader(string(c.Body()))).Decode(&input); err != nil {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "Invalid JSON", "")
	}
	if input.Version == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "version is required", "version")
	}

	ctx := c.UserContext()
	exists, _ := h.repo.Exists(ctx, planID, input.Version)
	if !exists {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Plan version not found", "")
	}

	if !input.Force {
		count, _ := h.repo.CountActiveSubscriptions(ctx, planID, input.Version)
		if count > 0 {
			return apperr.WriteError(c, fiber.StatusConflict, "CONFLICT",
				fmt.Sprintf("%d active subscription(s) use this version; pass force:true to deprecate anyway", count), "")
		}
	}

	plan, err := h.repo.Deprecate(ctx, planID, input.Version, time.Now().UTC())
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	h.audit.Log("price_plan.version_deprecated", "price_plan", planID, map[string]any{
		"version": input.Version,
	})
	return apperr.WriteJSON(c, fiber.StatusOK, plan)
}

// GetEntitlements handles GET /v1/price-plans/:id/versions/:version/entitlements.
func (h *Handler) GetEntitlements(c *fiber.Ctx) error {
	planID := c.Params("id")
	version := c.Params("version")
	ctx := c.UserContext()

	exists, _ := h.repo.Exists(ctx, planID, version)
	if !exists {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Plan version not found", "")
	}

	defs, err := h.repo.ListEntitlements(ctx, planID, version)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK,
		domain.CursorPage[domain.EntitlementDefinition]{Data: defs, HasMore: false})
}