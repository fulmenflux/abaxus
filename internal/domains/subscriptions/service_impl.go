package subscriptions

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog"
)

type subscriptionService struct {
	repo  SubscriptionRepository
	audit *audit.Writer
	log   zerolog.Logger
}

func newSubscriptionService(repo SubscriptionRepository, auditWriter *audit.Writer, log zerolog.Logger) SubscriptionService {
	return &subscriptionService{repo: repo, audit: auditWriter, log: log}
}

func (s *subscriptionService) Create(ctx context.Context, input domain.SubscriptionInput) (domain.Subscription, error) {
	if input.CustomerID == "" || input.PlanID == "" || input.StartDate == "" {
		return domain.Subscription{}, &domain.APIError{Code: "VALIDATION_ERROR",
			Message: "customer_id, plan_id, start_date are required"}
	}

	startDate, err := time.Parse(time.RFC3339, input.StartDate)
	if err != nil {
		return domain.Subscription{}, &domain.APIError{Code: "VALIDATION_ERROR",
			Message: "start_date must be ISO8601", Field: "start_date"}
	}

	var endDate *time.Time
	if input.EndDate != "" {
		ed, err := time.Parse(time.RFC3339, input.EndDate)
		if err != nil {
			return domain.Subscription{}, &domain.APIError{Code: "VALIDATION_ERROR",
				Message: "end_date must be ISO8601", Field: "end_date"}
		}
		endDate = &ed
	}

	planVersion := input.PlanVersion
	if planVersion == "" {
		planVersion, err = s.repo.GetLatestPlanVersion(ctx, input.PlanID)
		if err == pgx.ErrNoRows {
			return domain.Subscription{}, &domain.APIError{Code: "NOT_FOUND",
				Message: "Plan not found", Field: "plan_id"}
		}
		if err != nil {
			return domain.Subscription{}, err
		}
	} else {
		exists, err := s.repo.PlanVersionExists(ctx, input.PlanID, planVersion)
		if err != nil || !exists {
			return domain.Subscription{}, &domain.APIError{Code: "NOT_FOUND",
				Message: "Plan version not found", Field: "plan_version"}
		}
	}

	dupExists, err := s.repo.ExistsDuplicate(ctx, input.CustomerID, input.PlanID, "", startDate)
	if err != nil {
		return domain.Subscription{}, err
	}
	if dupExists {
		return domain.Subscription{}, &domain.APIError{Code: "DUPLICATE_SUBSCRIPTION",
			Message: "An active subscription for this customer and plan already exists in the same billing period",
			Field:   "plan_id"}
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

	if err := s.repo.Insert(ctx, sub); err != nil {
		return domain.Subscription{}, err
	}

	s.audit.LogCtx(ctx, "subscription.created", "subscription", sub.ID, map[string]any{
		"customer_id":  sub.CustomerID,
		"plan_id":      sub.PlanID,
		"plan_version": sub.PlanVersion,
	})
	return sub, nil
}

func (s *subscriptionService) List(ctx context.Context, customerID string) ([]domain.Subscription, error) {
	return s.repo.List(ctx, customerID)
}

func (s *subscriptionService) Update(ctx context.Context, id string, patch domain.SubscriptionPatch) (domain.Subscription, error) {
	cur, err := s.repo.GetByID(ctx, id)
	if err == pgx.ErrNoRows {
		return domain.Subscription{}, &domain.APIError{Code: "NOT_FOUND", Message: "subscription not found", Field: "id"}
	}
	if err != nil {
		return domain.Subscription{}, err
	}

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
			return domain.Subscription{}, &domain.APIError{Code: "INVALID_STATUS_TRANSITION",
				Message: fmt.Sprintf("cannot transition from %q to %q", cur.Status, *patch.Status),
				Field:   "status"}
		}
	}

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
			return domain.Subscription{}, &domain.APIError{Code: "VALIDATION_ERROR",
				Message: "start_date must be ISO8601", Field: "start_date"}
		}
		effectiveStart = t
	}

	if patch.CustomerID != nil || patch.PlanID != nil || patch.StartDate != nil {
		dupExists, err := s.repo.ExistsDuplicate(ctx, effectiveCustomer, effectivePlan, id, effectiveStart)
		if err != nil {
			return domain.Subscription{}, err
		}
		if dupExists {
			return domain.Subscription{}, &domain.APIError{Code: "DUPLICATE_SUBSCRIPTION",
				Message: "An active subscription for this customer and plan already exists in the same billing period",
				Field:   "plan_id"}
		}
	}

	if patch.PlanID != nil && patch.PlanVersion == nil {
		newVersion, err := s.repo.GetLatestPlanVersion(ctx, *patch.PlanID)
		if err == pgx.ErrNoRows {
			return domain.Subscription{}, &domain.APIError{Code: "NOT_FOUND", Message: "plan not found", Field: "plan_id"}
		}
		if err != nil {
			return domain.Subscription{}, err
		}
		patch.PlanVersion = &newVersion
	}

	fields := SubscriptionUpdateFields{
		CustomerID:  patch.CustomerID,
		PlanID:      patch.PlanID,
		PlanVersion: patch.PlanVersion,
		Status:      patch.Status,
	}
	if patch.StartDate != nil {
		fields.StartDate = &effectiveStart
	}

	updated, err := s.repo.Update(ctx, id, fields)
	if err != nil {
		return domain.Subscription{}, err
	}

	s.audit.LogCtx(ctx, "subscription.updated", "subscription", id, map[string]any{
		"customer_id": updated.CustomerID,
		"plan_id":     updated.PlanID,
		"status":      updated.Status,
	})
	return updated, nil
}

func (s *subscriptionService) CreateAmendment(ctx context.Context, subID string, input domain.AmendmentInput) (domain.SubscriptionAmendment, error) {
	if !validAmendmentTypes[input.Type] {
		return domain.SubscriptionAmendment{}, &domain.APIError{Code: "VALIDATION_ERROR",
			Message: "type must be one of: plan_change, override_update, pause, resume, cancel", Field: "type"}
	}
	if input.Type == "plan_change" && input.NewPlanID == "" {
		return domain.SubscriptionAmendment{}, &domain.APIError{Code: "VALIDATION_ERROR",
			Message: "new_plan_id is required for plan_change", Field: "new_plan_id"}
	}
	if input.Type == "override_update" && len(input.Overrides) == 0 {
		return domain.SubscriptionAmendment{}, &domain.APIError{Code: "VALIDATION_ERROR",
			Message: "overrides is required for override_update", Field: "overrides"}
	}

	sub, err := s.repo.GetByID(ctx, subID)
	if err == pgx.ErrNoRows {
		return domain.SubscriptionAmendment{}, &domain.APIError{Code: "NOT_FOUND", Message: "Subscription not found"}
	}
	if err != nil {
		return domain.SubscriptionAmendment{}, err
	}
	if sub.Status == "cancelled" {
		return domain.SubscriptionAmendment{}, &domain.APIError{Code: "CONFLICT",
			Message: "cannot amend a cancelled subscription"}
	}

	var effectiveAt time.Time
	if input.EffectiveAt != "" {
		effectiveAt, err = time.Parse(time.RFC3339, input.EffectiveAt)
		if err != nil {
			return domain.SubscriptionAmendment{}, &domain.APIError{Code: "VALIDATION_ERROR",
				Message: "effective_at must be RFC3339", Field: "effective_at"}
		}
	} else if input.ApplyAtPeriodEnd {
		effectiveAt = nextPeriodEnd(sub.BillingAnchor, time.Now().UTC())
	} else {
		effectiveAt = time.Now().UTC()
	}

	newPlanVersion := input.NewPlanVersion
	if input.Type == "plan_change" {
		if newPlanVersion == "" {
			newPlanVersion, err = s.repo.GetLatestPlanVersion(ctx, input.NewPlanID)
			if err == pgx.ErrNoRows {
				return domain.SubscriptionAmendment{}, &domain.APIError{Code: "NOT_FOUND",
					Message: "target plan not found or all versions deprecated", Field: "new_plan_id"}
			}
			if err != nil {
				return domain.SubscriptionAmendment{}, err
			}
			input.NewPlanVersion = newPlanVersion
		} else {
			deprecatedAt, err := s.repo.GetPlanVersionDeprecatedAt(ctx, input.NewPlanID, newPlanVersion)
			if err == pgx.ErrNoRows {
				return domain.SubscriptionAmendment{}, &domain.APIError{Code: "NOT_FOUND",
					Message: "target plan version not found", Field: "new_plan_version"}
			}
			if err != nil {
				return domain.SubscriptionAmendment{}, err
			}
			if deprecatedAt != nil {
				return domain.SubscriptionAmendment{}, &domain.APIError{Code: "CONFLICT",
					Message: "target plan version is deprecated", Field: "new_plan_version"}
			}
		}
	}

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

	if err := s.repo.InsertAmendment(ctx, amd); err != nil {
		return domain.SubscriptionAmendment{}, err
	}

	s.audit.LogCtx(ctx, "subscription.amendment_scheduled", "subscription", subID, map[string]any{
		"amendment_id": amd.ID,
		"type":         amd.Type,
		"effective_at": amd.EffectiveAt,
	})
	return amd, nil
}

func (s *subscriptionService) ListAmendments(ctx context.Context, subID string) ([]domain.SubscriptionAmendment, error) {
	return s.repo.ListAmendments(ctx, subID)
}

func (s *subscriptionService) CancelAmendment(ctx context.Context, subID, amdID string) error {
	status, err := s.repo.GetAmendmentStatus(ctx, amdID, subID)
	if err == pgx.ErrNoRows {
		return &domain.APIError{Code: "NOT_FOUND", Message: "Amendment not found"}
	}
	if err != nil {
		return err
	}
	if status == "applied" {
		return &domain.APIError{Code: "CONFLICT", Message: "amendment has already been applied"}
	}
	if status == "cancelled" {
		return &domain.APIError{Code: "CONFLICT", Message: "amendment is already cancelled"}
	}

	if err := s.repo.CancelAmendment(ctx, amdID); err != nil {
		return err
	}
	s.audit.LogCtx(ctx, "subscription.amendment_cancelled", "subscription", subID, map[string]any{
		"amendment_id": amdID,
	})
	return nil
}

func (s *subscriptionService) ProcessAmendments(ctx context.Context) error {
	pending, err := s.repo.GetDueAmendments(ctx, amendmentBatchSize)
	if err != nil {
		return err
	}
	for _, row := range pending {
		if err := s.repo.ApplyAmendment(ctx, row); err != nil {
			s.log.Error().Err(err).
				Str("amendment_id", row.ID).
				Str("type", row.Type).
				Msg("amendment worker: apply failed")
			continue
		}
		s.log.Info().
			Str("amendment_id", row.ID).
			Str("subscription_id", row.SubID).
			Str("type", row.Type).
			Msg("amendment applied")
	}
	return nil
}
