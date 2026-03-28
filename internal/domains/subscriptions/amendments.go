package subscriptions

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5"
)

// validAmendmentTypes is the set of recognised amendment type values.
var validAmendmentTypes = map[string]bool{
	"plan_change":     true,
	"override_update": true,
	"pause":           true,
	"resume":          true,
	"cancel":          true,
}

// CreateAmendment handles POST /v1/subscriptions/:id/amendments.
func (h *Handler) CreateAmendment(c *fiber.Ctx) error {
	subID := c.Params("id")
	var input domain.AmendmentInput
	if !apperr.ReadJSON(c, &input) {
		return nil
	}

	if !validAmendmentTypes[input.Type] {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"type must be one of: plan_change, override_update, pause, resume, cancel", "type")
	}
	if input.Type == "plan_change" && input.NewPlanID == "" {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"new_plan_id is required for plan_change", "new_plan_id")
	}
	if input.Type == "override_update" && len(input.Overrides) == 0 {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"overrides is required for override_update", "overrides")
	}

	ctx := c.UserContext()

	// Load subscription to validate it exists and get billing_anchor.
	var billingAnchor int
	var status string
	err := h.db.QueryRow(ctx,
		`SELECT billing_anchor, status FROM subscriptions WHERE id = $1`,
		subID,
	).Scan(&billingAnchor, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Subscription not found", "")
	}
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	if status == "cancelled" {
		return apperr.WriteError(c, fiber.StatusConflict, "CONFLICT",
			"cannot amend a cancelled subscription", "")
	}

	// Resolve effective_at.
	var effectiveAt time.Time
	if input.EffectiveAt != "" {
		effectiveAt, err = time.Parse(time.RFC3339, input.EffectiveAt)
		if err != nil {
			return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
				"effective_at must be RFC3339", "effective_at")
		}
	} else if input.ApplyAtPeriodEnd {
		effectiveAt = nextPeriodEnd(billingAnchor, time.Now().UTC())
	} else {
		effectiveAt = time.Now().UTC()
	}

	// For plan_change, verify the target version exists and is not deprecated.
	newPlanVersion := input.NewPlanVersion
	if input.Type == "plan_change" {
		if newPlanVersion == "" {
			// Resolve to latest non-deprecated version.
			err = h.db.QueryRow(ctx,
				`SELECT version FROM price_plans
				  WHERE id = $1 AND deprecated_at IS NULL
				  ORDER BY created_at DESC LIMIT 1`,
				input.NewPlanID,
			).Scan(&newPlanVersion)
			if errors.Is(err, pgx.ErrNoRows) {
				return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND",
					"target plan not found or all versions deprecated", "new_plan_id")
			}
			if err != nil {
				return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
			}
			input.NewPlanVersion = newPlanVersion
		} else {
			var deprecatedAt *time.Time
			err = h.db.QueryRow(ctx,
				`SELECT deprecated_at FROM price_plans WHERE id=$1 AND version=$2`,
				input.NewPlanID, newPlanVersion,
			).Scan(&deprecatedAt)
			if errors.Is(err, pgx.ErrNoRows) {
				return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND",
					"target plan version not found", "new_plan_version")
			}
			if deprecatedAt != nil {
				return apperr.WriteError(c, fiber.StatusConflict, "CONFLICT",
					"target plan version is deprecated", "new_plan_version")
			}
		}
	}

	// Build type-specific payload.
	var payload json.RawMessage
	switch input.Type {
	case "plan_change":
		payload, _ = json.Marshal(map[string]any{
			"new_plan_id":      input.NewPlanID,
			"new_plan_version": input.NewPlanVersion,
		})
	case "override_update":
		payload = input.Overrides
	default:
		payload = json.RawMessage(`{}`)
	}

	amd := domain.SubscriptionAmendment{
		ID:               "amd_" + idgen.NewULID(),
		SubscriptionID:   subID,
		Type:             input.Type,
		Status:           "scheduled",
		EffectiveAt:      effectiveAt,
		ApplyAtPeriodEnd: input.ApplyAtPeriodEnd,
		Payload:          payload,
		CreatedAt:        time.Now().UTC(),
	}

	_, err = h.db.Exec(ctx,
		`INSERT INTO subscription_amendments
		    (id, subscription_id, type, status, effective_at, apply_at_period_end, payload)
		 VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		amd.ID, amd.SubscriptionID, amd.Type, amd.Status,
		amd.EffectiveAt, amd.ApplyAtPeriodEnd, amd.Payload,
	)
	if err != nil {
		h.log.Error().Err(err).Msg("insert amendment")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	h.audit.Log("subscription.amendment_scheduled", "subscription", subID, map[string]any{
		"amendment_id":  amd.ID,
		"type":          amd.Type,
		"effective_at":  amd.EffectiveAt,
	})
	return apperr.WriteJSON(c, fiber.StatusCreated, amd)
}

// ListAmendments handles GET /v1/subscriptions/:id/amendments.
func (h *Handler) ListAmendments(c *fiber.Ctx) error {
	subID := c.Params("id")
	ctx := c.UserContext()

	rows, err := h.db.Query(ctx,
		`SELECT id, subscription_id, type, status, effective_at, apply_at_period_end,
		        payload, applied_at, cancelled_at, created_at
		 FROM subscription_amendments
		 WHERE subscription_id = $1
		 ORDER BY created_at DESC`,
		subID,
	)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	defer rows.Close()

	var amds []domain.SubscriptionAmendment
	for rows.Next() {
		var a domain.SubscriptionAmendment
		if err := rows.Scan(
			&a.ID, &a.SubscriptionID, &a.Type, &a.Status,
			&a.EffectiveAt, &a.ApplyAtPeriodEnd,
			&a.Payload, &a.AppliedAt, &a.CancelledAt, &a.CreatedAt,
		); err != nil {
			continue
		}
		amds = append(amds, a)
	}
	if amds == nil {
		amds = []domain.SubscriptionAmendment{}
	}
	return apperr.WriteJSON(c, fiber.StatusOK,
		domain.CursorPage[domain.SubscriptionAmendment]{Data: amds, HasMore: false})
}

// CancelAmendment handles DELETE /v1/subscriptions/:id/amendments/:amendment_id.
func (h *Handler) CancelAmendment(c *fiber.Ctx) error {
	subID := c.Params("id")
	amdID := c.Params("amendment_id")
	ctx := c.UserContext()

	var currentStatus string
	err := h.db.QueryRow(ctx,
		`SELECT status FROM subscription_amendments WHERE id=$1 AND subscription_id=$2`,
		amdID, subID,
	).Scan(&currentStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "Amendment not found", "")
	}

	if currentStatus == "applied" {
		return apperr.WriteError(c, fiber.StatusConflict, "CONFLICT",
			"amendment has already been applied", "")
	}
	if currentStatus == "cancelled" {
		return apperr.WriteError(c, fiber.StatusConflict, "CONFLICT",
			"amendment is already cancelled", "")
	}

	_, err = h.db.Exec(ctx,
		`UPDATE subscription_amendments SET status='cancelled', cancelled_at=NOW()
		 WHERE id=$1 AND status='scheduled'`,
		amdID,
	)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	h.audit.Log("subscription.amendment_cancelled", "subscription", subID, map[string]any{
		"amendment_id": amdID,
	})
	return c.SendStatus(fiber.StatusNoContent)
}

// nextPeriodEnd returns the next occurrence of billing anchor day after now.
func nextPeriodEnd(anchor int, now time.Time) time.Time {
	if anchor <= 0 {
		anchor = 1
	}
	for delta := 0; delta <= 2; delta++ {
		t := time.Date(now.Year(), now.Month()+time.Month(delta), anchor, 0, 0, 0, 0, time.UTC)
		if t.After(now) && t.Day() == anchor {
			return t
		}
	}
	// Fallback: first of next month (handles anchor days that overflow short months).
	next := now.AddDate(0, 1, 0)
	return time.Date(next.Year(), next.Month(), 1, 0, 0, 0, 0, time.UTC)
}
