// Package projectctx carries the project a request is scoped to. It has no dependencies so that
// every layer (middleware, audit, payments, repositories) can read it without import cycles.
package projectctx

import "context"

type key struct{}

// With returns a child context scoped to the project.
func With(ctx context.Context, id string) context.Context { return context.WithValue(ctx, key{}, id) }

// From returns the project of the request, or "" for the master key without X-Project-ID.
func From(ctx context.Context) string {
	s, _ := ctx.Value(key{}).(string)
	return s
}
