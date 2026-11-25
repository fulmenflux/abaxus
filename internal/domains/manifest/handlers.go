package manifest

import (
	"context"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/metrics"
	"github.com/abaxus/abaxus-api/internal/domains/priceplans"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// store adapts the metric and plan repositories to Store.
type store struct {
	metrics metrics.MetricRepository
	plans   priceplans.PricePlanRepository
}

func (s store) ListMetrics(ctx context.Context) ([]domain.Metric, error) {
	return s.metrics.List(ctx, false)
}
func (s store) InsertMetric(ctx context.Context, m domain.Metric) error {
	return s.metrics.Insert(ctx, m)
}
func (s store) UpdateMetric(ctx context.Context, key, name string, props []string, skew *int, policy *string) error {
	if err := s.metrics.UpdateDisplayName(ctx, key, name); err != nil {
		return err
	}
	if err := s.metrics.UpdateFilterableProps(ctx, key, props); err != nil {
		return err
	}
	return s.metrics.UpdatePolicy(ctx, key, skew, policy)
}
func (s store) LatestPlans(ctx context.Context) ([]domain.PricePlan, error) {
	return s.plans.ListLatest(ctx)
}
func (s store) InsertPlan(ctx context.Context, p domain.PricePlan, raw []byte) error {
	return s.plans.Insert(ctx, p, raw)
}

// NewStore returns the Store backed by the metric and plan tables.
func NewStore(db *pgxpool.Pool) Store {
	return store{metrics: metrics.NewPostgresRepository(db), plans: priceplans.NewPostgresRepository(db)}
}

// Handler serves /v1/manifest.
type Handler struct {
	st    Store
	log   zerolog.Logger
	audit *audit.Writer
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{
		st:    NewStore(app.DB),
		log:   app.Log,
		audit: app.Audit,
	}
}

// Apply handles POST /v1/manifest/apply?dry_run=true. The body is YAML or JSON.
// Nothing is changed when dry_run is true or any resource is invalid or in conflict.
func (h *Handler) Apply(c *fiber.Ctx) error {
	m, err := Parse(c.Body())
	if err != nil {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR", err.Error(), "")
	}
	ctx := c.UserContext()
	rep, steps, err := Plan(ctx, h.st, m)
	if err != nil {
		h.log.Error().Err(err).Msg("plan manifest")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Could not read current configuration", "")
	}
	rep.DryRun = c.QueryBool("dry_run", false)
	status := fiber.StatusOK
	if !rep.OK() {
		status = fiber.StatusUnprocessableEntity
	} else if !rep.DryRun {
		if rep, err = Apply(ctx, rep, steps); err != nil {
			h.log.Error().Err(err).Msg("apply manifest")
			return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
				"Applying stopped part-way. Apply again: finished resources report unchanged.", "")
		}
		counts := map[string]int{}
		for _, r := range rep.Results {
			counts[string(r.Action)]++
		}
		h.audit.LogCtx(c.UserContext(), "manifest.applied", "project", "", map[string]any{"results": counts})
	}
	return apperr.WriteJSON(c, status, rep)
}

// Export handles GET /v1/manifest. Answers YAML unless Accept is application/json.
func (h *Handler) Export(c *fiber.Ctx) error {
	m, err := Export(c.UserContext(), h.st)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	if c.Accepts("application/yaml", "application/json") == "application/json" {
		return apperr.WriteJSON(c, fiber.StatusOK, m)
	}
	out, err := YAML(m)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Render failed", "")
	}
	c.Set(fiber.HeaderContentType, "application/yaml")
	return c.Send(out)
}
