package projects

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type postgresProjectRepository struct {
	db *pgxpool.Pool
}

// NewPostgresRepository returns a ProjectRepository backed by PostgreSQL.
func NewPostgresRepository(db *pgxpool.Pool) ProjectRepository {
	return &postgresProjectRepository{db: db}
}

const projCols = `id, name, description, status, created_at, updated_at`

func scanProject(row pgx.Row) (*domain.Project, error) {
	var p domain.Project
	err := row.Scan(&p.ID, &p.Name, &p.Description, &p.Status, &p.CreatedAt, &p.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &p, err
}

func (r *postgresProjectRepository) Insert(ctx context.Context, p domain.Project) error {
	_, err := r.db.Exec(ctx,
		`INSERT INTO projects (id, name, description, status) VALUES ($1,$2,$3,$4)`,
		p.ID, p.Name, p.Description, p.Status,
	)
	return err
}

func (r *postgresProjectRepository) List(ctx context.Context) ([]domain.Project, error) {
	rows, err := r.db.Query(ctx,
		`SELECT `+projCols+` FROM projects ORDER BY created_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []domain.Project
	for rows.Next() {
		var p domain.Project
		if err := rows.Scan(&p.ID, &p.Name, &p.Description, &p.Status, &p.CreatedAt, &p.UpdatedAt); err != nil {
			continue
		}
		items = append(items, p)
	}
	return items, rows.Err()
}

func (r *postgresProjectRepository) Get(ctx context.Context, id string) (*domain.Project, error) {
	return scanProject(r.db.QueryRow(ctx,
		`SELECT `+projCols+` FROM projects WHERE id = $1`, id))
}

func (r *postgresProjectRepository) Update(ctx context.Context, id string, patch domain.ProjectPatch) (*domain.Project, error) {
	setClauses := []string{"updated_at = NOW()"}
	args := []any{}
	idx := 1

	if patch.Name != nil {
		setClauses = append(setClauses, fmt.Sprintf("name = $%d", idx))
		args = append(args, *patch.Name)
		idx++
	}
	if patch.Description != nil {
		setClauses = append(setClauses, fmt.Sprintf("description = $%d", idx))
		args = append(args, *patch.Description)
		idx++
	}
	if patch.Status != nil {
		setClauses = append(setClauses, fmt.Sprintf("status = $%d", idx))
		args = append(args, *patch.Status)
		idx++
	}
	args = append(args, id)

	q := fmt.Sprintf(`UPDATE projects SET %s WHERE id = $%d RETURNING `+projCols,
		strings.Join(setClauses, ", "), idx)
	return scanProject(r.db.QueryRow(ctx, q, args...))
}

func (r *postgresProjectRepository) Archive(ctx context.Context, id string) (bool, error) {
	tag, err := r.db.Exec(ctx,
		`UPDATE projects SET status = 'archived', updated_at = NOW() WHERE id = $1 AND status != 'archived'`, id)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}
