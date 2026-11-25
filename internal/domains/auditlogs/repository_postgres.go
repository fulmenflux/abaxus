package auditlogs

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/jackc/pgx/v5/pgxpool"
)

type postgresAuditLogRepository struct {
	db *pgxpool.Pool
}

// NewPostgresRepository returns an AuditLogRepository backed by PostgreSQL.
func NewPostgresRepository(db *pgxpool.Pool) AuditLogRepository {
	return &postgresAuditLogRepository{db: db}
}

func (r *postgresAuditLogRepository) GetCursorPosition(ctx context.Context, cursorID string) (time.Time, string, error) {
	var t time.Time
	var id string
	err := r.db.QueryRow(ctx, `SELECT created_at, id FROM audit_logs WHERE id = $1`, cursorID).Scan(&t, &id)
	return t, id, err
}

func (r *postgresAuditLogRepository) List(ctx context.Context, f AuditLogFilter) ([]domain.AuditLog, error) {
	whereClauses := []string{}
	args := []any{}
	idx := 1

	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("project_id = $%d", idx))
		args = append(args, pid)
		idx++
	}
	if f.EventType != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("event_type = $%d", idx))
		args = append(args, f.EventType)
		idx++
	}
	if f.EntityType != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("entity_type = $%d", idx))
		args = append(args, f.EntityType)
		idx++
	}
	if f.EntityID != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("entity_id = $%d", idx))
		args = append(args, f.EntityID)
		idx++
	}
	if f.From != nil {
		whereClauses = append(whereClauses, fmt.Sprintf("created_at >= $%d", idx))
		args = append(args, *f.From)
		idx++
	}
	if f.To != nil {
		whereClauses = append(whereClauses, fmt.Sprintf("created_at <= $%d", idx))
		args = append(args, *f.To)
		idx++
	}
	if f.CursorTime != nil {
		whereClauses = append(whereClauses, fmt.Sprintf("(created_at, id) < ($%d, $%d)", idx, idx+1))
		args = append(args, *f.CursorTime, f.CursorID)
		idx += 2
	}

	where := ""
	if len(whereClauses) > 0 {
		where = "WHERE " + strings.Join(whereClauses, " AND ")
	}

	args = append(args, f.Limit+1)
	query := fmt.Sprintf(`
		SELECT seq, id, event_type, entity_type, entity_id, actor, metadata, created_at, prev_hash, hash
		FROM audit_logs
		%s
		ORDER BY created_at DESC, id DESC
		LIMIT $%d`, where, idx)

	rows, err := r.db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	items := make([]domain.AuditLog, 0, f.Limit)
	for rows.Next() {
		var a domain.AuditLog
		dest := []any{&a.Seq, &a.ID, &a.EventType, &a.EntityType, &a.EntityID,
			&a.Actor, &a.Metadata, &a.CreatedAt, &a.PrevHash, &a.Hash}
		if len(rows.FieldDescriptions()) > len(dest) { // verification also reads the owning project
			dest = append(dest, &a.ProjectID)
		}
		if err := rows.Scan(dest...); err != nil {
			continue
		}
		items = append(items, a)
	}
	return items, rows.Err()
}

// Export returns entries matching f, oldest first, capped at ExportMaxRows.
func (r *postgresAuditLogRepository) Export(ctx context.Context, f AuditLogFilter) ([]domain.AuditLog, error) {
	whereClauses := []string{}
	args := []any{}
	idx := 1

	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("project_id = $%d", idx))
		args = append(args, pid)
		idx++
	}
	if f.EventType != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("event_type = $%d", idx))
		args = append(args, f.EventType)
		idx++
	}
	if f.EntityType != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("entity_type = $%d", idx))
		args = append(args, f.EntityType)
		idx++
	}
	if f.EntityID != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("entity_id = $%d", idx))
		args = append(args, f.EntityID)
		idx++
	}
	if f.From != nil {
		whereClauses = append(whereClauses, fmt.Sprintf("created_at >= $%d", idx))
		args = append(args, *f.From)
		idx++
	}
	if f.To != nil {
		whereClauses = append(whereClauses, fmt.Sprintf("created_at <= $%d", idx))
		args = append(args, *f.To)
		idx++
	}

	where := ""
	if len(whereClauses) > 0 {
		where = "WHERE " + strings.Join(whereClauses, " AND ")
	}
	args = append(args, ExportMaxRows)
	query := fmt.Sprintf(`
		SELECT seq, id, event_type, entity_type, entity_id, actor, metadata, created_at, prev_hash, hash
		FROM audit_logs
		%s
		ORDER BY seq ASC
		LIMIT $%d`, where, idx)

	return r.queryAuditLogs(ctx, query, args...)
}

// Trail returns every entry for one entity, oldest first.
func (r *postgresAuditLogRepository) Trail(ctx context.Context, entityType, entityID string) ([]domain.AuditLog, error) {
	whereClauses := []string{"entity_type = $1", "entity_id = $2"}
	args := []any{entityType, entityID}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("project_id = $%d", len(args)+1))
		args = append(args, pid)
	}
	query := fmt.Sprintf(`
		SELECT seq, id, event_type, entity_type, entity_id, actor, metadata, created_at, prev_hash, hash
		FROM audit_logs
		WHERE %s
		ORDER BY seq ASC`, strings.Join(whereClauses, " AND "))

	return r.queryAuditLogs(ctx, query, args...)
}

// ListForVerify returns every entry in this project, oldest first (by seq).
func (r *postgresAuditLogRepository) ListForVerify(ctx context.Context) ([]domain.AuditLog, error) {
	query := `SELECT seq, id, event_type, entity_type, entity_id, actor, metadata, created_at, prev_hash, hash, project_id
		FROM audit_logs`
	args := []any{}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		query += ` WHERE project_id = $1`
		args = append(args, pid)
	}
	query += ` ORDER BY seq ASC`
	return r.queryAuditLogs(ctx, query, args...)
}

// queryAuditLogs runs query (already fully built, including args) and scans
// every row into a domain.AuditLog slice. Shared by Export/Trail/ListForVerify.
func (r *postgresAuditLogRepository) queryAuditLogs(ctx context.Context, query string, args ...any) ([]domain.AuditLog, error) {
	rows, err := r.db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []domain.AuditLog
	for rows.Next() {
		var a domain.AuditLog
		dest := []any{&a.Seq, &a.ID, &a.EventType, &a.EntityType, &a.EntityID,
			&a.Actor, &a.Metadata, &a.CreatedAt, &a.PrevHash, &a.Hash}
		if len(rows.FieldDescriptions()) > len(dest) { // verification also reads the owning project
			dest = append(dest, &a.ProjectID)
		}
		if err := rows.Scan(dest...); err != nil {
			continue
		}
		items = append(items, a)
	}
	return items, rows.Err()
}
