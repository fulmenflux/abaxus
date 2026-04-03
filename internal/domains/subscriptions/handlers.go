// Package subscriptions handles subscription creation, listing, and updates.
package subscriptions

import (
	"errors"
	"fmt"
	"strings"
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

	// Duplicate check: reject if an active subscription for the same customer+plan
	// already starts within the same calendar month.
	var dupExists bool
	if err := h.db.QueryRow(c.UserContext(), `
		SELECT EXISTS(
			SELECT 1 FROM subscriptions
			WHERE customer_id = $1
			  AND plan_id     = $2
			  AND status      = 'active'
			  AND date_trunc('month', start_date AT TIME ZONE 'UTC') =
			      date_trunc('month', $3::timestamptz AT TIME ZONE 'UTC')
		)`, input.CustomerID, input.PlanID, startDate,
	).Scan(&dupExists); err != nil {
		h.log.Error().Err(err).Msg("duplicate subscription check")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"Failed to validate subscription uniqueness", "")
	}
	if dupExists {
		return apperr.WriteError(c, fiber.StatusConflict, "DUPLICATE_SUBSCRIPTION",
			"An active subscription for this customer and plan already exists in the same billing period", "plan_id")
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

// Update handles PATCH /v1/subscriptions/:id.
// Supports changing customer_id, plan_id, plan_version, start_date, and status.
func (h *Handler) Update(c *fiber.Ctx) error {
	id := c.Params("id")
	ctx := c.UserContext()

	var patch domain.SubscriptionPatch
	if !apperr.ReadJSON(c, &patch) {
		return nil
	}

	// Load current row.
	var cur domain.Subscription
	err := h.db.QueryRow(ctx,
		`SELECT id, customer_id, plan_id, plan_version, start_date, status FROM subscriptions WHERE id = $1`, id,
	).Scan(&cur.ID, &cur.CustomerID, &cur.PlanID, &cur.PlanVersion, &cur.StartDate, &cur.Status)
	if errors.Is(err, pgx.ErrNoRows) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "subscription not found", "id")
	}
	if err != nil {
		h.log.Error().Err(err).Msg("load subscription for patch")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "database error", "")
	}

	// Validate status transition if requested.
	if patch.Status != nil && *patch.Status != cur.Status {
		allowed := map[string][]string{
			"active":    {"cancelled", "paused"},
			"paused":    {"active", "cancelled"},
			"cancelled": {},
		}
		ok := false
		for _, s := range allowed[cur.Status] {
			if s == *patch.Status {
				ok = true
				break
			}
		}
		if !ok {
			return apperr.WriteError(c, fiber.StatusUnprocessableEntity, "INVALID_STATUS_TRANSITION",
				fmt.Sprintf("cannot transition from %q to %q", cur.Status, *patch.Status), "status")
		}
	}

	// Resolve effective values for duplicate check.
	effectiveCustomer := cur.CustomerID
	if patch.CustomerID != nil {
		effectiveCustomer = *patch.CustomerID
	}
	effectivePlan := cur.PlanID
	if patch.PlanID != nil {
		effectivePlan = *patch.PlanID
	}
	effectiveStart := cur.StartDate
	if patch.StartDate != nil {
		t, err := time.Parse(time.RFC3339, *patch.StartDate)
		if err != nil {
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
				"start_date must be ISO8601", "start_date")
		}
		effectiveStart = t
	}

	// Duplicate check (exclude self).
	if patch.CustomerID != nil || patch.PlanID != nil || patch.StartDate != nil {
		var dupExists bool
		if err := h.db.QueryRow(ctx, `
			SELECT EXISTS(
				SELECT 1 FROM subscriptions
				WHERE customer_id = $1
				  AND plan_id     = $2
				  AND status      = 'active'
				  AND id         != $3
				  AND date_trunc('month', start_date AT TIME ZONE 'UTC') =
				      date_trunc('month', $4::timestamptz AT TIME ZONE 'UTC')
			)`, effectiveCustomer, effectivePlan, id, effectiveStart,
		).Scan(&dupExists); err != nil {
			h.log.Error().Err(err).Msg("duplicate subscription check on update")
			return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "database error", "")
		}
		if dupExists {
			return apperr.WriteError(c, fiber.StatusConflict, "DUPLICATE_SUBSCRIPTION",
				"An active subscription for this customer and plan already exists in the same billing period", "plan_id")
		}
	}

	// Resolve new plan version if plan changed.
	if patch.PlanID != nil && patch.PlanVersion == nil {
		var newVersion string
		err := h.db.QueryRow(ctx,
			`SELECT version FROM price_plans WHERE id = $1 ORDER BY created_at DESC LIMIT 1`, *patch.PlanID,
		).Scan(&newVersion)
		if errors.Is(err, pgx.ErrNoRows) {
			return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "plan not found", "plan_id")
		}
		if err != nil {
			return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "database error", "")
		}
		patch.PlanVersion = &newVersion
	}

	// Build dynamic SET clause.
	setClauses := []string{}
	args := []any{}
	i := 1

	if patch.CustomerID != nil {
		setClauses = append(setClauses, fmt.Sprintf("customer_id = $%d", i))
		args = append(args, *patch.CustomerID)
		i++
	}
	if patch.PlanID != nil {
		setClauses = append(setClauses, fmt.Sprintf("plan_id = $%d", i))
		args = append(args, *patch.PlanID)
		i++
	}
	if patch.PlanVersion != nil {
		setClauses = append(setClauses, fmt.Sprintf("plan_version = $%d", i))
		args = append(args, *patch.PlanVersion)
		i++
	}
	if patch.StartDate != nil {
		setClauses = append(setClauses, fmt.Sprintf("start_date = $%d", i))
		args = append(args, effectiveStart)
		i++
	}
	if patch.Status != nil {
		setClauses = append(setClauses, fmt.Sprintf("status = $%d", i))
		args = append(args, *patch.Status)
		i++
	}

	if len(setClauses) == 0 {
		// Nothing to update — return current row as-is.
	} else {
		args = append(args, id)
		query := fmt.Sprintf(`UPDATE subscriptions SET %s WHERE id = $%d`,
			strings.Join(setClauses, ", "), i)
		if _, err := h.db.Exec(ctx, query, args...); err != nil {
			h.log.Error().Err(err).Msg("update subscription")
			return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "database error", "")
		}
	}

	// Reload and return.
	var updated domain.Subscription
	if err := h.db.QueryRow(ctx,
		`SELECT id, customer_id, plan_id, plan_version, start_date, end_date, overrides, billing_anchor, status, created_at
		 FROM subscriptions WHERE id = $1`, id,
	).Scan(&updated.ID, &updated.CustomerID, &updated.PlanID, &updated.PlanVersion,
		&updated.StartDate, &updated.EndDate, &updated.Overrides, &updated.BillingAnchor,
		&updated.Status, &updated.CreatedAt,
	); err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "database error", "")
	}

	h.audit.Log("subscription.updated", "subscription", id, map[string]any{
		"customer_id": updated.CustomerID,
		"plan_id":     updated.PlanID,
		"status":      updated.Status,
	})
	return apperr.WriteJSON(c, fiber.StatusOK, updated)
}
