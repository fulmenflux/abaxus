package settings

import (
	"context"

	"github.com/abaxus/abaxus-api/internal/domain"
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
	row := r.db.QueryRow(ctx,
		`SELECT section_name, section_order, page_name, page_order, settings, updated_at
		 FROM settings WHERE section_name = $1 AND page_name = $2`,
		section, page,
	)
	return scanSettings(row)
}

func (r *postgresSettingsRepository) Upsert(ctx context.Context, inp SettingsUpsertInput) (domain.SettingsRow, error) {
	row := r.db.QueryRow(ctx,
		`INSERT INTO settings (section_name, section_order, page_name, page_order, settings, updated_at)
		 VALUES ($1, $2, $3, $4, $5, NOW())
		 ON CONFLICT (section_name, page_name) DO UPDATE
		   SET section_order = EXCLUDED.section_order,
		       page_order    = EXCLUDED.page_order,
		       settings      = EXCLUDED.settings,
		       updated_at    = NOW()
		 RETURNING section_name, section_order, page_name, page_order, settings, updated_at`,
		inp.Section, inp.SectionOrder, inp.Page, inp.PageOrder, inp.Settings,
	)
	return scanSettings(row)
}

func (r *postgresSettingsRepository) List(ctx context.Context) ([]domain.SettingsRow, error) {
	rows, err := r.db.Query(ctx,
		`SELECT section_name, section_order, page_name, page_order, settings, updated_at
		 FROM settings ORDER BY section_order ASC, page_order ASC`)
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