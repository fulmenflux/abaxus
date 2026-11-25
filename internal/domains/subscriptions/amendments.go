package subscriptions

import (
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/gofiber/fiber/v2"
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
	amd, err := h.svc.CreateAmendment(c.UserContext(), subID, input)
	if err != nil {
		return writeSubError(c, err)
	}
	return apperr.WriteJSON(c, fiber.StatusCreated, amd)
}

// ListAmendments handles GET /v1/subscriptions/:id/amendments.
func (h *Handler) ListAmendments(c *fiber.Ctx) error {
	amds, err := h.svc.ListAmendments(c.UserContext(), c.Params("id"))
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	if amds == nil {
		amds = []domain.SubscriptionAmendment{}
	}
	return apperr.WriteJSON(c, fiber.StatusOK,
		domain.CursorPage[domain.SubscriptionAmendment]{Data: amds, HasMore: false})
}

// CancelAmendment handles DELETE /v1/subscriptions/:id/amendments/:amendment_id.
func (h *Handler) CancelAmendment(c *fiber.Ctx) error {
	if err := h.svc.CancelAmendment(c.UserContext(), c.Params("id"), c.Params("amendment_id")); err != nil {
		return writeSubError(c, err)
	}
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
	next := now.AddDate(0, 1, 0)
	return time.Date(next.Year(), next.Month(), 1, 0, 0, 0, 0, time.UTC)
}
