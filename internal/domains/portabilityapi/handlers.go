// Package portabilityapi serves GET /v1/export. Import is the CLI's job
// (abaxus-cli import): a bundle can be far larger than an API request may be.
package portabilityapi

import (
	"bufio"
	"context"
	"fmt"
	"time"

	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/abaxus/abaxus-api/internal/portability"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// Handler serves the export endpoint.
type Handler struct {
	db    *pgxpool.Pool
	log   zerolog.Logger
	audit *audit.Writer
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler { return &Handler{db: app.DB, log: app.Log, audit: app.Audit} }

// Export handles GET /v1/export: the whole project as an NDJSON bundle.
//
// The bundle streams, so a failure part-way leaves a file without its footer,
// which import refuses as incomplete. A very large project can outlast the
// server's write timeout: use abaxus-cli export for those.
func (h *Handler) Export(c *fiber.Ctx) error {
	project := middleware.ProjectIDFromContext(c.UserContext())
	if project == "" {
		project = "proj_default"
	}
	name := fmt.Sprintf("abaxus-%s-%s.ndjson", project, time.Now().UTC().Format("20060102-150405"))
	c.Set(fiber.HeaderContentType, "application/x-ndjson")
	c.Set(fiber.HeaderContentDisposition, `attachment; filename="`+name+`"`)
	h.audit.Log("project.exported", "project", project, nil)

	c.Context().SetBodyStreamWriter(func(w *bufio.Writer) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
		defer cancel()
		if _, err := portability.Export(ctx, h.db, project, w); err != nil {
			h.log.Error().Err(err).Str("project", project).Msg("export failed part-way; the file has no footer")
		}
		_ = w.Flush()
	})
	return nil
}
