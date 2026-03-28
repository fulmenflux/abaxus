// Package entitlements resolves customer access rights derived from their
// active subscriptions' price plan entitlement definitions.
package entitlements

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// Handler serves GET /v1/entitlements and GET /v1/entitlements/check.
type Handler struct {
	db  *pgxpool.Pool
	log zerolog.Logger
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{db: app.DB, log: app.Log}
}

// ── Internal types ────────────────────────────────────────────────────────────

type activeSub struct {
	id          string
	planID      string
	planVersion string
}

// rawDef holds one entitlement row before merging.
type rawDef struct {
	domain.EntitlementDefinition
}

// ── Resolve handles GET /v1/entitlements?customer_id= ─────────────────────────

func (h *Handler) Resolve(c *fiber.Ctx) error {
	customerID := c.Query("customer_id")
	if customerID == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"customer_id is required", "customer_id")
	}

	ctx := c.UserContext()

	subs, err := h.activeSubscriptions(ctx, customerID)
	if err != nil {
		h.log.Error().Err(err).Msg("load active subscriptions")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	sources := make([]string, 0, len(subs))
	for _, s := range subs {
		sources = append(sources, s.id)
	}

	defs, err := h.loadDefinitions(ctx, subs)
	if err != nil {
		h.log.Error().Err(err).Msg("load entitlement definitions")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	merged := mergeDefinitions(defs)

	periodStart, periodEnd := currentPeriod()
	for i := range merged {
		if merged[i].Type == "limit" && merged[i].MetricKey != "" {
			usage, err := h.currentUsage(ctx, customerID, merged[i].MetricKey, periodStart, periodEnd)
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

// ── Check handles GET /v1/entitlements/check?customer_id=&feature_key= ────────

func (h *Handler) Check(c *fiber.Ctx) error {
	customerID := c.Query("customer_id")
	featureKey := c.Query("feature_key")
	if customerID == "" || featureKey == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"customer_id and feature_key are required", "")
	}

	ctx := c.UserContext()

	subs, err := h.activeSubscriptions(ctx, customerID)
	if err != nil {
		h.log.Error().Err(err).Msg("load active subscriptions")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	defs, err := h.loadDefinitions(ctx, subs)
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
			periodStart, periodEnd := currentPeriod()
			usage, err := h.currentUsage(ctx, customerID, e.MetricKey, periodStart, periodEnd)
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

	// Feature not found on any active subscription.
	return apperr.WriteJSON(c, fiber.StatusOK, domain.EntitlementCheckResponse{
		CustomerID: customerID,
		FeatureKey: featureKey,
		Granted:    false,
	})
}

// ── DB helpers ────────────────────────────────────────────────────────────────

func (h *Handler) activeSubscriptions(ctx context.Context, customerID string) ([]activeSub, error) {
	rows, err := h.db.Query(ctx,
		`SELECT id, plan_id, plan_version
		 FROM subscriptions
		 WHERE customer_id = $1 AND status = 'active'
		 ORDER BY created_at ASC`,
		customerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var subs []activeSub
	for rows.Next() {
		var s activeSub
		if err := rows.Scan(&s.id, &s.planID, &s.planVersion); err != nil {
			continue
		}
		subs = append(subs, s)
	}
	return subs, rows.Err()
}

func (h *Handler) loadDefinitions(ctx context.Context, subs []activeSub) ([]rawDef, error) {
	if len(subs) == 0 {
		return nil, nil
	}

	// Build (plan_id, plan_version) IN list.
	args := make([]any, 0, len(subs)*2)
	placeholders := make([]string, 0, len(subs))
	for i, s := range subs {
		placeholders = append(placeholders, fmt.Sprintf("($%d,$%d)", i*2+1, i*2+2))
		args = append(args, s.planID, s.planVersion)
	}

	query := `SELECT id, plan_id, plan_version, feature_key, display_name, type, value,
	                 COALESCE(metric_key,''), created_at
	          FROM entitlement_definitions
	          WHERE (plan_id, plan_version) IN (` + joinStrings(placeholders, ",") + `)`

	rows, err := h.db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var defs []rawDef
	for rows.Next() {
		var d rawDef
		if err := rows.Scan(
			&d.ID, &d.PlanID, &d.PlanVersion,
			&d.FeatureKey, &d.DisplayName, &d.Type, &d.Value,
			&d.MetricKey, &d.CreatedAt,
		); err != nil {
			continue
		}
		defs = append(defs, d)
	}
	return defs, rows.Err()
}

func (h *Handler) currentUsage(
	ctx context.Context,
	customerID, metricKey string,
	periodStart, periodEnd time.Time,
) (float64, error) {
	var val float64
	err := h.db.QueryRow(ctx,
		`SELECT COALESCE(SUM(agg_value),0)
		 FROM usage_aggregates
		 WHERE customer_id  = $1
		   AND metric_key   = $2
		   AND period_start >= $3
		   AND period_start <  $4`,
		customerID, metricKey, periodStart, periodEnd,
	).Scan(&val)
	return val, err
}

// ── Merge logic ───────────────────────────────────────────────────────────────

// mergeDefinitions applies per-type merge rules across definitions from
// potentially multiple subscriptions:
//
//	boolean — OR  (granted if any subscription grants it)
//	limit   — SUM (additive across subscriptions, e.g. base + add-on)
//	custom  — latest plan_version wins
func mergeDefinitions(defs []rawDef) []domain.ResolvedEntitlement {
	type accumulator struct {
		displayName string
		entType     string
		metricKey   string
		boolVal     bool            // boolean merge state
		limitSum    float64         // limit merge state
		customRaw   json.RawMessage // custom merge state
		customVer   string          // plan_version for custom tie-break
	}

	acc := make(map[string]*accumulator)
	order := make([]string, 0) // preserve stable order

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

// ── Utilities ─────────────────────────────────────────────────────────────────

// currentPeriod returns the start and end of the current UTC calendar month.
func currentPeriod() (time.Time, time.Time) {
	now := time.Now().UTC()
	start := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	return start, start.AddDate(0, 1, 0)
}

// jsonFloat parses a JSON number. Returns nil if the value is not a number.
func jsonFloat(raw json.RawMessage) *float64 {
	var f float64
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil
	}
	return &f
}

func joinStrings(ss []string, sep string) string {
	out := ""
	for i, s := range ss {
		if i > 0 {
			out += sep
		}
		out += s
	}
	return out
}
