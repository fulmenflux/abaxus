// Package health provides liveness and readiness probe handlers.
package health

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Handler serves /health and /health/ready.
type Handler struct {
	db *pgxpool.Pool
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{db: app.DB}
}

// Live handles GET /health — always 200 if the process is running.
func (h *Handler) Live(c *fiber.Ctx) error {
	return apperr.WriteJSON(c, fiber.StatusOK, map[string]string{"status": "alive"})
}

// Ready handles GET /health/ready — 200 only when the database is reachable.
func (h *Handler) Ready(c *fiber.Ctx) error {
	ctx, cancel := context.WithTimeout(c.UserContext(), 2*time.Second)
	defer cancel()
	if err := h.db.Ping(ctx); err != nil {
		return apperr.WriteJSON(c, fiber.StatusServiceUnavailable,
			map[string]string{"status": "not_ready", "reason": "database unreachable"})
	}
	return apperr.WriteJSON(c, fiber.StatusOK, map[string]string{"status": "ready"})
}
