package entitlements

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/jackc/pgx/v5/pgxpool"
)

type postgresEntitlementRepository struct {
	db *pgxpool.Pool
}

// NewPostgresRepository returns an EntitlementRepository backed by PostgreSQL.
func NewPostgresRepository(db *pgxpool.Pool) EntitlementRepository {
	return &postgresEntitlementRepository{db: db}
}

func (r *postgresEntitlementRepository) ListActiveSubscriptions(ctx context.Context, customerID string) ([]ActiveSubscriptionRow, error) {
	q := `SELECT id, plan_id, plan_version FROM subscriptions WHERE customer_id = $1 AND status = 'active'`
	args := []any{customerID}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		q += ` AND project_id = $2`
		args = append(args, pid)
	}
	q += ` ORDER BY created_at ASC`

	rows, err := r.db.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var subs []ActiveSubscriptionRow
	for rows.Next() {
		var s ActiveSubscriptionRow
		if err := rows.Scan(&s.ID, &s.PlanID, &s.PlanVersion); err != nil {
			continue
		}
		subs = append(subs, s)
	}
	return subs, rows.Err()
}

func (r *postgresEntitlementRepository) ListDefinitionsForPlans(ctx context.Context, plans []PlanKey) ([]domain.EntitlementDefinition, error) {
	if len(plans) == 0 {
		return nil, nil
	}

	args := make([]any, 0, len(plans)*2)
	placeholders := make([]string, 0, len(plans))
	for i, p := range plans {
		placeholders = append(placeholders, fmt.Sprintf("($%d,$%d)", i*2+1, i*2+2))
		args = append(args, p.PlanID, p.PlanVersion)
	}

	query := `SELECT id, plan_id, plan_version, feature_key, display_name, type, value,
	                 COALESCE(metric_key,''), created_at
	          FROM entitlement_definitions
	          WHERE (plan_id, plan_version) IN (` + strings.Join(placeholders, ",") + `)`
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		query += fmt.Sprintf(` AND project_id = $%d`, len(args)+1)
		args = append(args, pid)
	}

	return r.scanDefinitions(ctx, query, args...)
}

// ListDefinitionsForCustomer is ListActiveSubscriptions and
// ListDefinitionsForPlans in one round trip. The IN subquery keeps the set
// semantics of the IN list: a plan version held by two subscriptions is not
// counted twice (a join would double its limits).
func (r *postgresEntitlementRepository) ListDefinitionsForCustomer(ctx context.Context, customerID string) ([]domain.EntitlementDefinition, error) {
	subs := `SELECT plan_id, plan_version FROM subscriptions WHERE customer_id = $1 AND status = 'active'`
	query := `SELECT id, plan_id, plan_version, feature_key, display_name, type, value,
	                 COALESCE(metric_key,''), created_at
	          FROM entitlement_definitions
	          WHERE (plan_id, plan_version) IN (`
	args := []any{customerID}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		args = append(args, pid)
		query += subs + ` AND project_id = $2) AND project_id = $2`
	} else {
		query += subs + `)`
	}
	return r.scanDefinitions(ctx, query, args...)
}

func (r *postgresEntitlementRepository) scanDefinitions(ctx context.Context, query string, args ...any) ([]domain.EntitlementDefinition, error) {
	rows, err := r.db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var defs []domain.EntitlementDefinition
	for rows.Next() {
		var d domain.EntitlementDefinition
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

func (r *postgresEntitlementRepository) SumCurrentUsage(ctx context.Context, customerID, metricKey string) (float64, error) {
	now := time.Now().UTC()
	periodStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	periodEnd := periodStart.AddDate(0, 1, 0)

	q := `SELECT COALESCE(SUM(agg_value),0) FROM usage_aggregates
		 WHERE customer_id = $1 AND metric_key = $2 AND period_start >= $3 AND period_start < $4`
	args := []any{customerID, metricKey, periodStart, periodEnd}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		q += ` AND project_id = $5`
		args = append(args, pid)
	}

	var val float64
	err := r.db.QueryRow(ctx, q, args...).Scan(&val)
	return val, err
}
