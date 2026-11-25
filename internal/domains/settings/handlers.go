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
)

// Handler serves /v1/settings endpoints.
type Handler struct {
	repo  SettingsRepository
	audit *audit.Writer
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{repo: NewPostgresRepository(app.DB), audit: app.Audit}
}

// Get handles GET /v1/settings/:section/:page.
func (h *Handler) Get(c *fiber.Ctx) error {
	s, err := h.repo.Get(c.UserContext(), c.Params("section"), c.Params("page"))
	if errors.Is(err, pgx.ErrNoRows) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Settings not found", "")
	}
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, s)
}

// Upsert handles PUT /v1/settings/:section/:page.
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

	sectionOrder, pageOrder := 0, 0
	if input.SectionOrder != nil {
		sectionOrder = *input.SectionOrder
	}
	if input.PageOrder != nil {
		pageOrder = *input.PageOrder
	}

	s, err := h.repo.Upsert(c.UserContext(), SettingsUpsertInput{
		Section:      section,
		Page:         page,
		SectionOrder: sectionOrder,
		PageOrder:    pageOrder,
		Settings:     input.Settings,
	})
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Upsert failed", "")
	}
	h.audit.LogCtx(c.UserContext(), "settings.updated", "settings", section+"/"+page, nil)
	return apperr.WriteJSON(c, fiber.StatusOK, s)
}

// List handles GET /v1/settings.
func (h *Handler) List(c *fiber.Ctx) error {
	result, err := h.repo.List(c.UserContext())
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	if result == nil {
		result = []domain.SettingsRow{}
	}
	return apperr.WriteJSON(c, fiber.StatusOK, result)
}
