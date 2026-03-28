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
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// Handler serves /v1/price-plans endpoints.
type Handler struct {
	db    *pgxpool.Pool
	log   zerolog.Logger
	audit *audit.Writer
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{db: app.DB, log: app.Log, audit: app.Audit}
}

// Create handles POST /v1/price-plans.
// The plan body is stored verbatim as the definition JSONB column.
// Any entitlements declared in the body are also written to
// entitlement_definitions in the same transaction.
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

	ctx := c.UserContext()
	tx, err := h.db.Begin(ctx)
	if err != nil {
		h.log.Error().Err(err).Msg("begin transaction")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	_, err = tx.Exec(ctx,
		`INSERT INTO price_plans (id, version, name, currency, definition, effective_from, changelog)
		 VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		plan.ID, plan.Version, plan.Name, plan.Currency, body,
		nullableTime(plan.EffectiveFrom), nullableText(plan.Changelog),
	)
	if err != nil {
		if strings.Contains(err.Error(), "duplicate key") {
			return apperr.WriteError(c, fiber.StatusConflict, "CONFLICT",
				"Plan with this id and version already exists", "id")
		}
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to create plan", "")
	}

	for _, e := range plan.Entitlements {
		entID := "ent_" + idgen.NewULID()
		_, err = tx.Exec(ctx,
			`INSERT INTO entitlement_definitions
			    (id, plan_id, plan_version, feature_key, display_name, type, value, metric_key)
			 VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
			entID, plan.ID, plan.Version,
			e.FeatureKey, e.DisplayName, e.Type, e.Value,
			nullableString(e.MetricKey),
		)
		if err != nil {
			h.log.Error().Err(err).Str("feature_key", e.FeatureKey).Msg("insert entitlement")
			return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
		}
	}

	if err := tx.Commit(ctx); err != nil {
		h.log.Error().Err(err).Msg("commit plan transaction")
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
	rows, err := h.db.Query(c.UserContext(),
		`SELECT DISTINCT ON (id) id, version, name, currency, definition,
		        effective_from, changelog, deprecated_at, created_at
		 FROM price_plans ORDER BY id, created_at DESC`,
	)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Query failed", "")
	}
	defer rows.Close()

	plans := scanPlans(rows)
	if plans == nil {
		plans = []domain.PricePlan{}
	}
	return apperr.WriteJSON(c, fiber.StatusOK,
		domain.CursorPage[domain.PricePlan]{Data: plans, HasMore: false})
}

// GetVersions handles GET /v1/price-plans/:id/versions.
func (h *Handler) GetVersions(c *fiber.Ctx) error {
	planID := c.Params("id")
	rows, err := h.db.Query(c.UserContext(),
		`SELECT id, version, name, currency, definition,
		        effective_from, changelog, deprecated_at, created_at
		 FROM price_plans WHERE id = $1 ORDER BY created_at DESC`,
		planID,
	)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Query failed", "")
	}
	defer rows.Close()

	versions := scanPlans(rows)
	if versions == nil {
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

	var exists bool
	_ = h.db.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM price_plans WHERE id=$1 AND version=$2)`,
		planID, input.Version,
	).Scan(&exists)
	if !exists {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Plan version not found", "")
	}

	if !input.Force {
		var activeSubs int
		_ = h.db.QueryRow(ctx,
			`SELECT COUNT(*) FROM subscriptions WHERE plan_id=$1 AND plan_version=$2 AND status='active'`,
			planID, input.Version,
		).Scan(&activeSubs)
		if activeSubs > 0 {
			return apperr.WriteError(c, fiber.StatusConflict, "CONFLICT",
				fmt.Sprintf("%d active subscription(s) use this version; pass force:true to deprecate anyway", activeSubs), "")
		}
	}

	now := time.Now().UTC()
	_, err := h.db.Exec(ctx,
		`UPDATE price_plans SET deprecated_at=$1 WHERE id=$2 AND version=$3`,
		now, planID, input.Version,
	)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	h.audit.Log("price_plan.version_deprecated", "price_plan", planID, map[string]any{
		"version": input.Version,
	})

	var plan domain.PricePlan
	var def json.RawMessage
	err = h.db.QueryRow(ctx,
		`SELECT id, version, name, currency, definition, effective_from, changelog, deprecated_at, created_at
		 FROM price_plans WHERE id=$1 AND version=$2`,
		planID, input.Version,
	).Scan(&plan.ID, &plan.Version, &plan.Name, &plan.Currency, &def,
		&plan.EffectiveFrom, &plan.Changelog, &plan.DeprecatedAt, &plan.CreatedAt)
	if err == nil {
		_ = json.Unmarshal(def, &plan)
		plan.RawDef = def
	}
	return apperr.WriteJSON(c, fiber.StatusOK, plan)
}

// GetEntitlements handles GET /v1/price-plans/:id/versions/:version/entitlements.
func (h *Handler) GetEntitlements(c *fiber.Ctx) error {
	planID := c.Params("id")
	version := c.Params("version")
	ctx := c.UserContext()

	// Verify the plan version exists.
	var exists bool
	_ = h.db.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM price_plans WHERE id=$1 AND version=$2)`,
		planID, version,
	).Scan(&exists)
	if !exists {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Plan version not found", "")
	}

	rows, err := h.db.Query(ctx,
		`SELECT id, plan_id, plan_version, feature_key, display_name, type, value,
		        COALESCE(metric_key,''), created_at
		 FROM entitlement_definitions
		 WHERE plan_id=$1 AND plan_version=$2
		 ORDER BY created_at ASC`,
		planID, version,
	)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Query failed", "")
	}
	defer rows.Close()

	defs := make([]domain.EntitlementDefinition, 0)
	for rows.Next() {
		var d domain.EntitlementDefinition
		if err := rows.Scan(&d.ID, &d.PlanID, &d.PlanVersion,
			&d.FeatureKey, &d.DisplayName, &d.Type, &d.Value,
			&d.MetricKey, &d.CreatedAt,
		); err != nil {
			h.log.Error().Err(err).Msg("scan entitlement row")
			continue
		}
		defs = append(defs, d)
	}
	return apperr.WriteJSON(c, fiber.StatusOK,
		domain.CursorPage[domain.EntitlementDefinition]{Data: defs, HasMore: false})
}

// ── Helpers ───────────────────────────────────────────────────────────────────

func nullableString(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// scanPlans is a shared row scanner for list and versions queries.
// Expected column order: id, version, name, currency, definition,
//   effective_from, changelog, deprecated_at, created_at
func scanPlans(rows interface {
	Next() bool
	Scan(...any) error
}) []domain.PricePlan {
	var plans []domain.PricePlan
	for rows.Next() {
		var p domain.PricePlan
		var def json.RawMessage
		var changelog *string
		if err := rows.Scan(&p.ID, &p.Version, &p.Name, &p.Currency, &def,
			&p.EffectiveFrom, &changelog, &p.DeprecatedAt, &p.CreatedAt); err != nil {
			continue
		}
		_ = json.Unmarshal(def, &p)
		p.RawDef = def
		if changelog != nil {
			p.Changelog = *changelog
		}
		plans = append(plans, p)
	}
	return plans
}

func nullableText(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func nullableTime(t *time.Time) any {
	if t == nil {
		return nil
	}
	return *t
}
