package middleware

import (
	"context"

	"github.com/abaxus/abaxus-api/internal/projectctx"
)

// WithProjectID returns a child context carrying the resolved project ID.
func WithProjectID(ctx context.Context, id string) context.Context {
	return projectctx.With(ctx, id)
}

// ProjectIDFromContext extracts the project ID injected by the Auth middleware.
// Returns "" when called with the master key (superadmin bypass — no project filter).
func ProjectIDFromContext(ctx context.Context) string {
	return projectctx.From(ctx)
}
