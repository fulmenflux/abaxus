package metrics

import (
	"context"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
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
	_, err := r.db.Exec(ctx,
		`INSERT INTO metrics (key, display_name, aggregation_type, value_type, filterable_props)
		 VALUES ($1,$2,$3,$4,$5)`,
		m.Key, m.DisplayName, m.AggregationType, m.ValueType, m.FilterableProps,
	)
	return err
}

func (r *postgresMetricRepository) List(ctx context.Context, activeOnly bool) ([]domain.Metric, error) {
	query := `SELECT key, display_name, aggregation_type, value_type,
	           filterable_props, active, created_at FROM metrics`
	if activeOnly {
		query += ` WHERE active = true`
	}
	query += ` ORDER BY key`

	rows, err := r.db.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []domain.Metric
	for rows.Next() {
		var m domain.Metric
		var createdAt time.Time
		if err := rows.Scan(&m.Key, &m.DisplayName, &m.AggregationType, &m.ValueType,
			&m.FilterableProps, &m.Active, &createdAt); err != nil {
			continue
		}
		m.CreatedAt = createdAt.Format(time.RFC3339)
		items = append(items, m)
	}
	return items, rows.Err()
}

func (r *postgresMetricRepository) UpdateDisplayName(ctx context.Context, key, displayName string) error {
	_, err := r.db.Exec(ctx, `UPDATE metrics SET display_name = $1 WHERE key = $2`, displayName, key)
	return err
}

func (r *postgresMetricRepository) UpdateFilterableProps(ctx context.Context, key string, props []string) error {
	_, err := r.db.Exec(ctx, `UPDATE metrics SET filterable_props = $1 WHERE key = $2`, props, key)
	return err
}

func (r *postgresMetricRepository) Deactivate(ctx context.Context, key string) (bool, error) {
	tag, err := r.db.Exec(ctx,
		`UPDATE metrics SET active = false WHERE key = $1 AND active = true`, key)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func isUniqueViolation(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "duplicate key") || strings.Contains(msg, "unique")
}