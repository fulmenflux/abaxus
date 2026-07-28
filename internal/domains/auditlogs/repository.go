package auditlogs

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// AuditLogRepository defines data access for the auditlogs domain.
type AuditLogRepository interface {
	// List returns a cursor-paginated, filtered list of audit log entries.
	List(ctx context.Context, f AuditLogFilter) ([]domain.AuditLog, error)
	// GetCursorPosition returns the (created_at, id) pair for a given cursor ID,
	// used to build keyset pagination. Returns (zero, "", nil) when not found.
	GetCursorPosition(ctx context.Context, cursorID string) (time.Time, string, error)
	// Export returns all entries matching f (no pagination cursor), oldest
	// first, capped at ExportMaxRows — a warehouse-scale export sink is
	// Phase 5 (§13); this is the OSS, bounded, on-demand export (§11).
	Export(ctx context.Context, f AuditLogFilter) ([]domain.AuditLog, error)
	// Trail returns every entry for one entity, oldest first — the
	// chronological "what happened to this record" view (§11).
	Trail(ctx context.Context, entityType, entityID string) ([]domain.AuditLog, error)
	// ListForVerify returns every entry in this project, oldest first
	// (ordered by seq), for chain-integrity verification (ADR-004).
	ListForVerify(ctx context.Context) ([]domain.AuditLog, error)
}

// ExportMaxRows bounds the on-demand export endpoint. Larger exports belong
// in the Phase 5 usage/ledger export sinks (§13), not this endpoint.
const ExportMaxRows = 10000

// AuditLogFilter holds query parameters for audit log listing.
type AuditLogFilter struct {
	EventType  string
	EntityType string
	EntityID   string
	From       *time.Time
	To         *time.Time
	// CursorTime + CursorID are pre-resolved from a cursor ID by the handler.
	CursorTime *time.Time
	CursorID   string
	Limit      int
}
