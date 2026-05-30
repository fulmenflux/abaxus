package middleware

import "context"

type contextKey string

const projectIDKey contextKey = "project_id"

// WithProjectID returns a child context carrying the resolved project ID.
func WithProjectID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, projectIDKey, id)
}

// ProjectIDFromContext extracts the project ID injected by the Auth middleware.
// Returns "" when called with the master key (superadmin bypass — no project filter).
func ProjectIDFromContext(ctx context.Context) string {
	id, _ := ctx.Value(projectIDKey).(string)
	return id
}
