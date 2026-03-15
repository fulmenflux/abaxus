// Package priceplans handles price plan creation, listing, and version history.
package priceplans

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// Handler serves /v1/price-plans endpoints.
type Handler struct {
	db  *pgxpool.Pool
	log zerolog.Logger
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{db: app.DB, log: app.Log}
}

// Create handles POST /v1/price-plans.
func (h *Handler) Create(c *fiber.Ctx) error {
	body := c.Body()
	var plan domain.PricePlan
	if err := json.Unmarshal(body, &plan); err != nil {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", "Invalid JSON", "")
	}
	if plan.ID == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"id is required", "id")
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

	_, err := h.db.Exec(c.UserContext(),
		`INSERT INTO price_plans (id, version, name, currency, definition) VALUES ($1,$2,$3,$4,$5)`,
		plan.ID, plan.Version, plan.Name, plan.Currency, body,
	)
	if err != nil {
		if strings.Contains(err.Error(), "duplicate key") {
			return apperr.WriteError(c, fiber.StatusConflict, "CONFLICT",
				"Plan with this id and version already exists", "id")
		}
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to create plan", "")
	}

	plan.CreatedAt = time.Now().UTC()
	return apperr.WriteJSON(c, fiber.StatusCreated, plan)
}

// List handles GET /v1/price-plans — returns latest version of each plan.
func (h *Handler) List(c *fiber.Ctx) error {
	rows, err := h.db.Query(c.UserContext(),
		`SELECT DISTINCT ON (id) id, version, name, currency, definition, created_at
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
		`SELECT id, version, name, currency, definition, created_at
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

// scanPlans is a shared row scanner for both list and versions queries.
func scanPlans(rows interface {
	Next() bool
	Scan(...any) error
}) []domain.PricePlan {
	var plans []domain.PricePlan
	for rows.Next() {
		var p domain.PricePlan
		var def json.RawMessage
		if err := rows.Scan(&p.ID, &p.Version, &p.Name, &p.Currency, &def, &p.CreatedAt); err != nil {
			continue
		}
		_ = json.Unmarshal(def, &p)
		p.RawDef = def
		plans = append(plans, p)
	}
	return plans
}
