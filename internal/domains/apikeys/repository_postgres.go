package apikeys

import (
	"context"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/jackc/pgx/v5/pgxpool"
)

type postgresAPIKeyRepository struct {
	db *pgxpool.Pool
}

// NewPostgresRepository returns an APIKeyRepository backed by PostgreSQL.
func NewPostgresRepository(db *pgxpool.Pool) APIKeyRepository {
	return &postgresAPIKeyRepository{db: db}
}

func (r *postgresAPIKeyRepository) Insert(ctx context.Context, id, name, prefix, hash, keyType, projectID string) error {
	_, err := r.db.Exec(ctx,
		`INSERT INTO api_keys (id, name, prefix, key_hash, key_type, project_id) VALUES ($1,$2,$3,$4,$5,$6)`,
		id, name, prefix, hash, keyType, projectID,
	)
	return err
}

func (r *postgresAPIKeyRepository) List(ctx context.Context, projectID string) ([]domain.APIKey, error) {
	query := `SELECT id, name, prefix, key_type, project_id, active, created_at FROM api_keys`
	var args []any
	if projectID != "" {
		query += ` WHERE project_id = $1`
		args = append(args, projectID)
	}
	query += ` ORDER BY created_at DESC`

	rows, err := r.db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var keys []domain.APIKey
	for rows.Next() {
		var k domain.APIKey
		if err := rows.Scan(&k.ID, &k.Name, &k.Prefix, &k.KeyType, &k.ProjectID, &k.Active, &k.CreatedAt); err != nil {
			continue
		}
		keys = append(keys, k)
	}
	return keys, rows.Err()
}
