// Package subscriptions handles subscription creation and listing.
package subscriptions

import (
	"errors"
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// Handler serves /v1/subscriptions endpoints.
type Handler struct {
	db    *pgxpool.Pool
	log   zerolog.Logger
	audit *audit.Writer
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{db: app.DB, log: app.Log, audit: app.Audit}
}

// Create handles POST /v1/subscriptions.
func (h *Handler) Create(c *fiber.Ctx) error {
	var input domain.SubscriptionInput
	if !apperr.ReadJSON(c, &input) {
		return nil
	}
	if input.CustomerID == "" || input.PlanID == "" || input.StartDate == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"customer_id, plan_id, start_date are required", "")
	}

	startDate, err := time.Parse(time.RFC3339, input.StartDate)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"start_date must be ISO8601", "start_date")
	}

	var endDate *time.Time
	if input.EndDate != "" {
		ed, err := time.Parse(time.RFC3339, input.EndDate)
		if err != nil {
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
				"end_date must be ISO8601", "end_date")
		}
		endDate = &ed
	}

	// Resolve plan version: use specified or latest.
	planVersion := input.PlanVersion
	if planVersion == "" {
		err := h.db.QueryRow(c.UserContext(),
			`SELECT version FROM price_plans WHERE id = $1 ORDER BY created_at DESC LIMIT 1`,
			input.PlanID,
		).Scan(&planVersion)
		if errors.Is(err, pgx.ErrNoRows) {
			return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Plan not found", "plan_id")
		}
		if err != nil {
			return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
				"Failed to resolve plan version", "")
		}
	} else {
		var exists bool
		err := h.db.QueryRow(c.UserContext(),
			`SELECT EXISTS(SELECT 1 FROM price_plans WHERE id = $1 AND version = $2)`,
			input.PlanID, planVersion,
		).Scan(&exists)
		if err != nil || !exists {
			return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND",
				"Plan version not found", "plan_version")
		}
	}

	sub := domain.Subscription{
		ID:            "sub_" + idgen.NewULID(),
		CustomerID:    input.CustomerID,
		PlanID:        input.PlanID,
		PlanVersion:   planVersion,
		StartDate:     startDate,
		EndDate:       endDate,
		Overrides:     input.Overrides,
		BillingAnchor: input.BillingAnchor,
		Status:        "active",
		CreatedAt:     time.Now().UTC(),
	}

	_, err = h.db.Exec(c.UserContext(),
		`INSERT INTO subscriptions (id, customer_id, plan_id, plan_version, start_date, end_date, overrides, billing_anchor, status)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
		sub.ID, sub.CustomerID, sub.PlanID, sub.PlanVersion, sub.StartDate, sub.EndDate,
		sub.Overrides, sub.BillingAnchor, sub.Status,
	)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to create subscription", "")
	}

	h.audit.Log("subscription.created", "subscription", sub.ID, map[string]any{
		"customer_id":  sub.CustomerID,
		"plan_id":      sub.PlanID,
		"plan_version": sub.PlanVersion,
	})
	return apperr.WriteJSON(c, fiber.StatusCreated, sub)
}

// List handles GET /v1/subscriptions — optionally filtered by customer_id.
func (h *Handler) List(c *fiber.Ctx) error {
	customerID := c.Query("customer_id")
	query := `SELECT id, customer_id, plan_id, plan_version, start_date, end_date, overrides, billing_anchor, status, created_at
	          FROM subscriptions`
	var args []any
	if customerID != "" {
		query += ` WHERE customer_id = $1`
		args = append(args, customerID)
	}
	query += ` ORDER BY created_at DESC`

	rows, err := h.db.Query(c.UserContext(), query, args...)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "Query failed", "")
	}
	defer rows.Close()

	var subs []domain.Subscription
	for rows.Next() {
		var s domain.Subscription
		if err := rows.Scan(&s.ID, &s.CustomerID, &s.PlanID, &s.PlanVersion,
			&s.StartDate, &s.EndDate, &s.Overrides, &s.BillingAnchor, &s.Status, &s.CreatedAt); err != nil {
			continue
		}
		subs = append(subs, s)
	}
	if subs == nil {
		subs = []domain.Subscription{}
	}
	return apperr.WriteJSON(c, fiber.StatusOK, domain.CursorPage[domain.Subscription]{Data: subs, HasMore: false})
}
