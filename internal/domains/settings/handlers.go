// Package settings manages per-page JSON configuration stored in the settings table.
package settings

import (
	"errors"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Handler serves /v1/settings endpoints.
type Handler struct {
	db    *pgxpool.Pool
	audit *audit.Writer
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{db: app.DB, audit: app.Audit}
}

// Get handles GET /v1/settings/:section/:page.
// Returns 404 if the row does not exist yet.
func (h *Handler) Get(c *fiber.Ctx) error {
	section := c.Params("section")
	page := c.Params("page")

	row := h.db.QueryRow(c.UserContext(),
		`SELECT section_name, section_order, page_name, page_order, settings, updated_at
		 FROM settings WHERE section_name = $1 AND page_name = $2`,
		section, page,
	)
	s, err := scanSettings(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Settings not found", "")
	}
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, s)
}

// Upsert handles PUT /v1/settings/:section/:page.
// Creates or fully replaces the settings row for the given section/page.
func (h *Handler) Upsert(c *fiber.Ctx) error {
	section := c.Params("section")
	page := c.Params("page")

	var input domain.SettingsUpsertInput
	if !apperr.ReadJSON(c, &input) {
		return nil
	}
	if len(input.Settings) == 0 || string(input.Settings) == "null" {
		input.Settings = []byte("{}")
	}

	sectionOrder := 0
	if input.SectionOrder != nil {
		sectionOrder = *input.SectionOrder
	}
	pageOrder := 0
	if input.PageOrder != nil {
		pageOrder = *input.PageOrder
	}

	row := h.db.QueryRow(c.UserContext(),
		`INSERT INTO settings (section_name, section_order, page_name, page_order, settings, updated_at)
		 VALUES ($1, $2, $3, $4, $5, NOW())
		 ON CONFLICT (section_name, page_name) DO UPDATE
		   SET section_order = EXCLUDED.section_order,
		       page_order    = EXCLUDED.page_order,
		       settings      = EXCLUDED.settings,
		       updated_at    = NOW()
		 RETURNING section_name, section_order, page_name, page_order, settings, updated_at`,
		section, sectionOrder, page, pageOrder, input.Settings,
	)
	s, err := scanSettings(row)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Upsert failed", "")
	}
	h.audit.Log("settings.updated", "settings", section+"/"+page, nil)
	return apperr.WriteJSON(c, fiber.StatusOK, s)
}

// List handles GET /v1/settings.
// Returns all settings rows ordered by section_order, page_order.
func (h *Handler) List(c *fiber.Ctx) error {
	rows, err := h.db.Query(c.UserContext(),
		`SELECT section_name, section_order, page_name, page_order, settings, updated_at
		 FROM settings ORDER BY section_order ASC, page_order ASC`,
	)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	defer rows.Close()

	var result []domain.SettingsRow
	for rows.Next() {
		s, scanErr := scanSettings(rows)
		if scanErr != nil {
			continue
		}
		result = append(result, s)
	}
	if result == nil {
		result = []domain.SettingsRow{}
	}
	return apperr.WriteJSON(c, fiber.StatusOK, result)
}

// scanner is satisfied by both *pgx.Row and pgx.Rows.
type scanner interface {
	Scan(dest ...any) error
}

func scanSettings(row scanner) (domain.SettingsRow, error) {
	var s domain.SettingsRow
	err := row.Scan(
		&s.SectionName, &s.SectionOrder,
		&s.PageName, &s.PageOrder,
		&s.Settings, &s.UpdatedAt,
	)
	return s, err
}
