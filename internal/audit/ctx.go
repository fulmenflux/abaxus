package audit

import (
	"context"

	"github.com/abaxus/abaxus-api/internal/projectctx"
)

func projectFromContext(ctx context.Context) string {
	if p := projectctx.From(ctx); p != "" {
		return p
	}
	return DefaultProject
}
