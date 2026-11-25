package priceplans

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/jackc/pgx/v5/pgxpool"
)

type postgresPricePlanRepository struct {
	db *pgxpool.Pool
}

// NewPostgresRepository returns a PricePlanRepository backed by PostgreSQL.
func NewPostgresRepository(db *pgxpool.Pool) PricePlanRepository {
	return &postgresPricePlanRepository{db: db}
}

func (r *postgresPricePlanRepository) Insert(ctx context.Context, plan domain.PricePlan, rawBody []byte) error {
	projectID := middleware.ProjectIDFromContext(ctx)
	if projectID == "" {
		projectID = "proj_default"
	}

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	_, err = tx.Exec(ctx,
		`INSERT INTO price_plans (id, version, name, currency, definition, effective_from, changelog, project_id)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
		plan.ID, plan.Version, plan.Name, plan.Currency, rawBody,
		nullableTime(plan.EffectiveFrom), nullableText(plan.Changelog), projectID,
	)
	if err != nil {
		return err
	}

	for _, e := range plan.Entitlements {
		entID := "ent_" + idgen.NewULID()
		_, err = tx.Exec(ctx,
			`INSERT INTO entitlement_definitions
			    (id, plan_id, plan_version, feature_key, display_name, type, value, metric_key, project_id)
			 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
			entID, plan.ID, plan.Version,
			e.FeatureKey, e.DisplayName, e.Type, e.Value,
			nullableString(e.MetricKey), projectID,
		)
		if err != nil {
			return err
		}
	}

	return tx.Commit(ctx)
}

func (r *postgresPricePlanRepository) ListLatest(ctx context.Context) ([]domain.PricePlan, error) {
	q := `SELECT DISTINCT ON (id) id, version, name, currency, definition,
	        effective_from, changelog, deprecated_at, created_at
	 FROM price_plans`
	var args []any
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		q += ` WHERE project_id = $1`
		args = append(args, pid)
	}
	q += ` ORDER BY id, created_at DESC`
	rows, err := r.db.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanPlans(rows), nil
}

func (r *postgresPricePlanRepository) ListVersions(ctx context.Context, planID string) ([]domain.PricePlan, error) {
	q := `SELECT id, version, name, currency, definition,
	        effective_from, changelog, deprecated_at, created_at
	 FROM price_plans WHERE id = $1`
	args := []any{planID}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		q += ` AND project_id = $2`
		args = append(args, pid)
	}
	q += ` ORDER BY created_at DESC`
	rows, err := r.db.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanPlans(rows), nil
}

func (r *postgresPricePlanRepository) Exists(ctx context.Context, planID, version string) (bool, error) {
	var exists bool
	err := r.db.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM price_plans WHERE id=$1 AND version=$2 AND ($3 = '' OR project_id = $3))`, planID, version, middleware.ProjectIDFromContext(ctx),
	).Scan(&exists)
	return exists, err
}

func (r *postgresPricePlanRepository) CountActiveSubscriptions(ctx context.Context, planID, version string) (int, error) {
	var count int
	err := r.db.QueryRow(ctx,
		`SELECT COUNT(*) FROM subscriptions WHERE plan_id=$1 AND plan_version=$2 AND status='active' AND ($3 = '' OR project_id = $3)`,
		planID, version, middleware.ProjectIDFromContext(ctx),
	).Scan(&count)
	return count, err
}

func (r *postgresPricePlanRepository) Deprecate(ctx context.Context, planID, version string, at time.Time) (domain.PricePlan, error) {
	_, err := r.db.Exec(ctx,
		`UPDATE price_plans SET deprecated_at=$1 WHERE id=$2 AND version=$3 AND ($4 = '' OR project_id = $4)`, at, planID, version, middleware.ProjectIDFromContext(ctx))
	if err != nil {
		return domain.PricePlan{}, err
	}

	var plan domain.PricePlan
	var def json.RawMessage
	var changelog *string
	err = r.db.QueryRow(ctx,
		`SELECT id, version, name, currency, definition, effective_from, changelog, deprecated_at, created_at
		 FROM price_plans WHERE id=$1 AND version=$2 AND ($3 = '' OR project_id = $3)`, planID, version, middleware.ProjectIDFromContext(ctx),
	).Scan(&plan.ID, &plan.Version, &plan.Name, &plan.Currency, &def,
		&plan.EffectiveFrom, &changelog, &plan.DeprecatedAt, &plan.CreatedAt)
	if err != nil {
		return domain.PricePlan{}, err
	}
	if changelog != nil {
		plan.Changelog = *changelog
	}
	_ = json.Unmarshal(def, &plan)
	plan.RawDef = def
	return plan, nil
}

func (r *postgresPricePlanRepository) ListEntitlements(ctx context.Context, planID, version string) ([]domain.EntitlementDefinition, error) {
	rows, err := r.db.Query(ctx,
		`SELECT id, plan_id, plan_version, feature_key, display_name, type, value,
		        COALESCE(metric_key,''), created_at
		 FROM entitlement_definitions
		 WHERE plan_id=$1 AND plan_version=$2 AND ($3 = '' OR project_id = $3)
		 ORDER BY created_at ASC`,
		planID, version, middleware.ProjectIDFromContext(ctx),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	defs := make([]domain.EntitlementDefinition, 0)
	for rows.Next() {
		var d domain.EntitlementDefinition
		if err := rows.Scan(&d.ID, &d.PlanID, &d.PlanVersion,
			&d.FeatureKey, &d.DisplayName, &d.Type, &d.Value,
			&d.MetricKey, &d.CreatedAt,
		); err != nil {
			continue
		}
		defs = append(defs, d)
	}
	return defs, rows.Err()
}

// ── Helpers ───────────────────────────────────────────────────────────────────

func nullableString(s string) any {
	if s == "" {
		return nil
	}
	return s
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

func isUniqueViolation(err error) bool {
	return strings.Contains(err.Error(), "duplicate key")
}

// scanPlans scans price_plan rows with column order:
// id, version, name, currency, definition, effective_from, changelog, deprecated_at, created_at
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
