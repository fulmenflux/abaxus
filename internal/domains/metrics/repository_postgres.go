package metrics

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/jackc/pgx/v5/pgxpool"
)

type postgresMetricRepository struct {
	db *pgxpool.Pool
}

// NewPostgresRepository returns a MetricRepository backed by PostgreSQL.
func NewPostgresRepository(db *pgxpool.Pool) MetricRepository {
	return &postgresMetricRepository{db: db}
}

func (r *postgresMetricRepository) Insert(ctx context.Context, m domain.Metric) error {
	projectID := middleware.ProjectIDFromContext(ctx)
	if projectID == "" {
		projectID = "proj_default"
	}
	_, err := r.db.Exec(ctx,
		`INSERT INTO metrics (key, display_name, aggregation_type, value_type, filterable_props, project_id, clock_skew_tolerance_seconds, late_event_policy, kind)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
		m.Key, m.DisplayName, m.AggregationType, m.ValueType, m.FilterableProps, projectID,
		m.ClockSkewToleranceSeconds, m.LateEventPolicy, m.Kind,
	)
	return err
}

func (r *postgresMetricRepository) List(ctx context.Context, activeOnly bool) ([]domain.Metric, error) {
	projectID := middleware.ProjectIDFromContext(ctx)
	args := []any{}
	idx := 1
	query := `SELECT key, display_name, aggregation_type, value_type,
	           filterable_props, active, created_at,
	           clock_skew_tolerance_seconds, late_event_policy, kind FROM metrics WHERE 1=1`
	if projectID != "" {
		query += fmt.Sprintf(` AND project_id = $%d`, idx)
		args = append(args, projectID)
		idx++
	}
	if activeOnly {
		query += fmt.Sprintf(` AND active = $%d`, idx)
		args = append(args, true)
	}
	query += ` ORDER BY key`

	rows, err := r.db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []domain.Metric
	for rows.Next() {
		var m domain.Metric
		var createdAt time.Time
		if err := rows.Scan(&m.Key, &m.DisplayName, &m.AggregationType, &m.ValueType,
			&m.FilterableProps, &m.Active, &createdAt,
			&m.ClockSkewToleranceSeconds, &m.LateEventPolicy, &m.Kind); err != nil {
			continue
		}
		m.CreatedAt = createdAt.Format(time.RFC3339)
		items = append(items, m)
	}
	return items, rows.Err()
}

func (r *postgresMetricRepository) UpdateDisplayName(ctx context.Context, key, displayName string) error {
	q := `UPDATE metrics SET display_name = $1 WHERE key = $2`
	args := []any{displayName, key}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		q += ` AND project_id = $3`
		args = append(args, pid)
	}
	_, err := r.db.Exec(ctx, q, args...)
	return err
}

func (r *postgresMetricRepository) UpdateFilterableProps(ctx context.Context, key string, props []string) error {
	q := `UPDATE metrics SET filterable_props = $1 WHERE key = $2`
	args := []any{props, key}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		q += ` AND project_id = $3`
		args = append(args, pid)
	}
	_, err := r.db.Exec(ctx, q, args...)
	return err
}

func (r *postgresMetricRepository) UpdatePolicy(ctx context.Context, key string, clockSkewToleranceSeconds *int, lateEventPolicy *string) error {
	setClauses := []string{}
	args := []any{}
	idx := 1
	if clockSkewToleranceSeconds != nil {
		setClauses = append(setClauses, fmt.Sprintf("clock_skew_tolerance_seconds = $%d", idx))
		args = append(args, *clockSkewToleranceSeconds)
		idx++
	}
	if lateEventPolicy != nil {
		setClauses = append(setClauses, fmt.Sprintf("late_event_policy = $%d", idx))
		args = append(args, *lateEventPolicy)
		idx++
	}
	if len(setClauses) == 0 {
		return nil
	}
	q := fmt.Sprintf(`UPDATE metrics SET %s WHERE key = $%d`, strings.Join(setClauses, ", "), idx)
	args = append(args, key)
	idx++
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		q += fmt.Sprintf(` AND project_id = $%d`, idx)
		args = append(args, pid)
	}
	_, err := r.db.Exec(ctx, q, args...)
	return err
}

func (r *postgresMetricRepository) Deactivate(ctx context.Context, key string) (bool, error) {
	q := `UPDATE metrics SET active = false WHERE key = $1 AND active = true`
	args := []any{key}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		q += ` AND project_id = $2`
		args = append(args, pid)
	}
	tag, err := r.db.Exec(ctx, q, args...)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func isUniqueViolation(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "duplicate key") || strings.Contains(msg, "unique")
}
