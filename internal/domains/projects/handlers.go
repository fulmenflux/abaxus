package projects

import (
	"strings"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/gofiber/fiber/v2"
)

// Handler serves /v1/projects endpoints.
type Handler struct {
	repo  ProjectRepository
	audit *audit.Writer
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{
		repo:  NewPostgresRepository(app.DB),
		audit: app.Audit,
	}
}

// Create handles POST /v1/projects.
func (h *Handler) Create(c *fiber.Ctx) error {
	var input domain.ProjectInput
	if !apperr.ReadJSON(c, &input) {
		return nil
	}
	if strings.TrimSpace(input.Name) == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"name is required", "name")
	}
	p := domain.Project{
		ID:          "proj_" + idgen.NewULID(),
		Name:        input.Name,
		Description: input.Description,
		Status:      "active",
	}
	if err := h.repo.Insert(c.UserContext(), p); err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to create project", "")
	}
	h.audit.LogProject(p.ID, "project.created", "project", p.ID, map[string]any{"name": p.Name})
	return apperr.WriteJSON(c, fiber.StatusCreated, p)
}

// List handles GET /v1/projects.
func (h *Handler) List(c *fiber.Ctx) error {
	items, err := h.repo.List(c.UserContext())
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	if items == nil {
		items = []domain.Project{}
	}
	return apperr.WriteJSON(c, fiber.StatusOK, map[string]any{"data": items})
}

// Get handles GET /v1/projects/:id.
func (h *Handler) Get(c *fiber.Ctx) error {
	p, err := h.repo.Get(c.UserContext(), c.Params("id"))
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	if p == nil {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Project not found", "")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, p)
}

// Patch handles PATCH /v1/projects/:id.
func (h *Handler) Patch(c *fiber.Ctx) error {
	var patch domain.ProjectPatch
	if !apperr.ReadJSON(c, &patch) {
		return nil
	}
	if patch.Status != nil {
		switch *patch.Status {
		case "active", "archived":
		default:
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
				"status must be active or archived", "status")
		}
	}
	updated, err := h.repo.Update(c.UserContext(), c.Params("id"), patch)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Update failed", "")
	}
	if updated == nil {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Project not found", "")
	}
	h.audit.LogProject(updated.ID, "project.updated", "project", updated.ID, map[string]any{"name": updated.Name})
	return apperr.WriteJSON(c, fiber.StatusOK, updated)
}

// Archive handles DELETE /v1/projects/:id.
func (h *Handler) Archive(c *fiber.Ctx) error {
	found, err := h.repo.Archive(c.UserContext(), c.Params("id"))
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Archive failed", "")
	}
	if !found {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Project not found or already archived", "")
	}
	h.audit.LogProject(c.Params("id"), "project.archived", "project", c.Params("id"), nil)
	return c.SendStatus(fiber.StatusNoContent)
}
