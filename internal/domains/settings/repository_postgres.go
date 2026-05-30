package settings

import (
	"context"
	"fmt"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/jackc/pgx/v5/pgxpool"
)

type postgresSettingsRepository struct {
	db *pgxpool.Pool
}

// NewPostgresRepository returns a SettingsRepository backed by PostgreSQL.
func NewPostgresRepository(db *pgxpool.Pool) SettingsRepository {
	return &postgresSettingsRepository{db: db}
}

func (r *postgresSettingsRepository) Get(ctx context.Context, section, page string) (domain.SettingsRow, error) {
	q := `SELECT section_name, section_order, page_name, page_order, settings, updated_at
		 FROM settings WHERE section_name = $1 AND page_name = $2`
	args := []any{section, page}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		q += fmt.Sprintf(` AND project_id = $%d`, len(args)+1)
		args = append(args, pid)
	}
	return scanSettings(r.db.QueryRow(ctx, q, args...))
}

func (r *postgresSettingsRepository) Upsert(ctx context.Context, inp SettingsUpsertInput) (domain.SettingsRow, error) {
	pid := middleware.ProjectIDFromContext(ctx)
	if pid == "" {
		pid = "proj_default"
	}
	row := r.db.QueryRow(ctx,
		`INSERT INTO settings (section_name, section_order, page_name, page_order, settings, project_id, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, NOW())
		 ON CONFLICT (section_name, page_name, project_id) DO UPDATE
		   SET section_order = EXCLUDED.section_order,
		       page_order    = EXCLUDED.page_order,
		       settings      = EXCLUDED.settings,
		       updated_at    = NOW()
		 RETURNING section_name, section_order, page_name, page_order, settings, updated_at`,
		inp.Section, inp.SectionOrder, inp.Page, inp.PageOrder, inp.Settings, pid,
	)
	return scanSettings(row)
}

func (r *postgresSettingsRepository) List(ctx context.Context) ([]domain.SettingsRow, error) {
	q := `SELECT section_name, section_order, page_name, page_order, settings, updated_at FROM settings`
	var args []any
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		q += fmt.Sprintf(` WHERE project_id = $1`)
		args = append(args, pid)
	}
	q += ` ORDER BY section_order ASC, page_order ASC`

	rows, err := r.db.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []domain.SettingsRow
	for rows.Next() {
		s, err := scanSettings(rows)
		if err != nil {
			continue
		}
		result = append(result, s)
	}
	return result, rows.Err()
}

type rowScanner interface{ Scan(dest ...any) error }

func scanSettings(row rowScanner) (domain.SettingsRow, error) {
	var s domain.SettingsRow
	err := row.Scan(&s.SectionName, &s.SectionOrder, &s.PageName, &s.PageOrder, &s.Settings, &s.UpdatedAt)
	return s, err
}