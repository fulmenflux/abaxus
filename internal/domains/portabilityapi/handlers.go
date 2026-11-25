// Package portabilityapi serves GET /v1/export and POST /v1/import. The import
// body streams and has its own, larger size limit (server.max_import_mb); for
// bundles beyond it, abaxus-cli import reads the file directly.
package portabilityapi

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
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

// Import handles POST /v1/import?dry_run=true: the body is a bundle.
//
// The project to import into is the caller's project (X-Project-ID with the
// master key, or the key's own); it must already exist. The body streams, so a
// bundle is not held in memory twice. Answers 422 with the report when a check
// fails (nothing is imported then), 400 for a bundle that is damaged, truncated
// or from a newer version.
func (h *Handler) Import(c *fiber.Ctx) error {
	target := middleware.ProjectIDFromContext(c.UserContext())
	if target == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"Select the project to import into (X-Project-ID header)", "project_id")
	}
	// Reading a big upload can take longer than the server's normal read timeout.
	if conn := c.Context().Conn(); conn != nil {
		_ = conn.SetReadDeadline(time.Now().Add(30 * time.Minute))
	}
	body := c.Request().BodyStream()
	if body == nil {
		body = bytes.NewReader(c.Body())
	}
	b, err := portability.Read(body)
	switch {
	case errors.Is(err, portability.ErrNewer), errors.Is(err, portability.ErrCorrupt), errors.Is(err, portability.ErrIncomplete),
		errors.Is(err, portability.ErrCountsWrong), errors.Is(err, portability.ErrNotABundle):
		return apperr.WriteError(c, fiber.StatusBadRequest, "BAD_BUNDLE", err.Error(), "")
	case err != nil:
		return apperr.WriteError(c, fiber.StatusBadRequest, "BAD_BUNDLE", "Could not read the bundle: "+err.Error(), "")
	}

	dry := c.QueryBool("dry_run", false)
	rep, err := portability.Import(c.UserContext(), h.db, target, b, dry)
	switch {
	case errors.Is(err, portability.ErrTargetMissing):
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", err.Error(), "project_id")
	case errors.Is(err, portability.ErrVerification):
		return apperr.WriteJSON(c, fiber.StatusUnprocessableEntity, rep)
	case err != nil:
		h.log.Error().Err(err).Str("project", target).Msg("import failed")
		return apperr.WriteError(c, fiber.StatusUnprocessableEntity, "IMPORT_FAILED", err.Error(), "")
	}
	if rep.Committed {
		h.audit.LogProject(target, "project.imported", "project", target, map[string]any{"from": rep.Source})
	}
	return apperr.WriteJSON(c, fiber.StatusOK, rep)
}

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
	h.audit.LogProject(project, "project.exported", "project", project, nil)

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
