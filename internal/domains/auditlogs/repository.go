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
}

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