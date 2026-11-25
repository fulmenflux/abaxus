package subscriptions

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type postgresSubscriptionRepository struct {
	db *pgxpool.Pool
}

// NewPostgresRepository returns a SubscriptionRepository backed by PostgreSQL.
func NewPostgresRepository(db *pgxpool.Pool) SubscriptionRepository {
	return &postgresSubscriptionRepository{db: db}
}

const subSelectCols = `id, customer_id, plan_id, plan_version, start_date, end_date, overrides, billing_anchor, status, created_at`

func (r *postgresSubscriptionRepository) Insert(ctx context.Context, sub domain.Subscription) error {
	projectID := middleware.ProjectIDFromContext(ctx)
	if projectID == "" {
		projectID = "proj_default"
	}
	_, err := r.db.Exec(ctx,
		`INSERT INTO subscriptions (id, customer_id, plan_id, plan_version, start_date, end_date, overrides, billing_anchor, status, project_id)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		sub.ID, sub.CustomerID, sub.PlanID, sub.PlanVersion, sub.StartDate, sub.EndDate,
		sub.Overrides, sub.BillingAnchor, sub.Status, projectID,
	)
	return err
}

func (r *postgresSubscriptionRepository) GetByID(ctx context.Context, id string) (domain.Subscription, error) {
	q := `SELECT ` + subSelectCols + ` FROM subscriptions WHERE id = $1`
	args := []any{id}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		q += ` AND project_id = $2`
		args = append(args, pid)
	}
	var s domain.Subscription
	err := r.db.QueryRow(ctx, q, args...).Scan(
		&s.ID, &s.CustomerID, &s.PlanID, &s.PlanVersion,
		&s.StartDate, &s.EndDate, &s.Overrides, &s.BillingAnchor, &s.Status, &s.CreatedAt)
	return s, err
}

func (r *postgresSubscriptionRepository) List(ctx context.Context, customerID string) ([]domain.Subscription, error) {
	projectID := middleware.ProjectIDFromContext(ctx)
	query := `SELECT ` + subSelectCols + ` FROM subscriptions WHERE 1=1`
	var args []any
	idx := 1
	if projectID != "" {
		query += fmt.Sprintf(` AND project_id = $%d`, idx)
		args = append(args, projectID)
		idx++
	}
	if customerID != "" {
		query += fmt.Sprintf(` AND customer_id = $%d`, idx)
		args = append(args, customerID)
	}
	query += ` ORDER BY created_at DESC`

	rows, err := r.db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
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
	return subs, rows.Err()
}

func (r *postgresSubscriptionRepository) Update(ctx context.Context, id string, fields SubscriptionUpdateFields) (domain.Subscription, error) {
	setClauses := []string{}
	args := []any{}
	i := 1

	if fields.CustomerID != nil {
		setClauses = append(setClauses, fmt.Sprintf("customer_id = $%d", i))
		args = append(args, *fields.CustomerID)
		i++
	}
	if fields.PlanID != nil {
		setClauses = append(setClauses, fmt.Sprintf("plan_id = $%d", i))
		args = append(args, *fields.PlanID)
		i++
	}
	if fields.PlanVersion != nil {
		setClauses = append(setClauses, fmt.Sprintf("plan_version = $%d", i))
		args = append(args, *fields.PlanVersion)
		i++
	}
	if fields.StartDate != nil {
		setClauses = append(setClauses, fmt.Sprintf("start_date = $%d", i))
		args = append(args, *fields.StartDate)
		i++
	}
	if fields.Status != nil {
		setClauses = append(setClauses, fmt.Sprintf("status = $%d", i))
		args = append(args, *fields.Status)
		i++
	}

	if len(setClauses) > 0 {
		args = append(args, id)
		query := fmt.Sprintf(`UPDATE subscriptions SET %s WHERE id = $%d`,
			strings.Join(setClauses, ", "), i)
		if _, err := r.db.Exec(ctx, query, args...); err != nil {
			return domain.Subscription{}, err
		}
	}

	return r.GetByID(ctx, id)
}

func (r *postgresSubscriptionRepository) ExistsDuplicate(ctx context.Context, customerID, planID, excludeID string, startDate time.Time) (bool, error) {
	query := `
		SELECT EXISTS(
			SELECT 1 FROM subscriptions
			WHERE customer_id = $1
			  AND plan_id     = $2
			  AND status      = 'active'
			  AND date_trunc('month', start_date AT TIME ZONE 'UTC') =
			      date_trunc('month', $3::timestamptz AT TIME ZONE 'UTC')`
	args := []any{customerID, planID, startDate}
	if excludeID != "" {
		query += fmt.Sprintf(` AND id != $%d`, len(args)+1)
		args = append(args, excludeID)
	}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		query += fmt.Sprintf(` AND project_id = $%d`, len(args)+1)
		args = append(args, pid)
	}
	query += `)`

	var exists bool
	err := r.db.QueryRow(ctx, query, args...).Scan(&exists)
	return exists, err
}

func (r *postgresSubscriptionRepository) GetLatestPlanVersion(ctx context.Context, planID string) (string, error) {
	var version string
	err := r.db.QueryRow(ctx,
		`SELECT version FROM price_plans WHERE id = $1 AND ($2 = '' OR project_id = $2) ORDER BY created_at DESC LIMIT 1`,
		planID, middleware.ProjectIDFromContext(ctx),
	).Scan(&version)
	return version, err
}

func (r *postgresSubscriptionRepository) PlanVersionExists(ctx context.Context, planID, version string) (bool, error) {
	var exists bool
	err := r.db.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM price_plans WHERE id = $1 AND version = $2 AND ($3 = '' OR project_id = $3))`,
		planID, version, middleware.ProjectIDFromContext(ctx),
	).Scan(&exists)
	return exists, err
}

func (r *postgresSubscriptionRepository) GetPlanVersionDeprecatedAt(ctx context.Context, planID, version string) (*time.Time, error) {
	var deprecatedAt *time.Time
	err := r.db.QueryRow(ctx,
		`SELECT deprecated_at FROM price_plans WHERE id=$1 AND version=$2 AND ($3 = '' OR project_id = $3)`,
		planID, version, middleware.ProjectIDFromContext(ctx),
	).Scan(&deprecatedAt)
	return deprecatedAt, err
}

func (r *postgresSubscriptionRepository) InsertAmendment(ctx context.Context, amd domain.SubscriptionAmendment) error {
	_, err := r.db.Exec(ctx,
		`INSERT INTO subscription_amendments
		    (id, subscription_id, type, status, effective_at, apply_at_period_end, payload)
		 VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		amd.ID, amd.SubscriptionID, amd.Type, amd.Status,
		amd.EffectiveAt, amd.ApplyAtPeriodEnd, amd.Payload,
	)
	return err
}

func (r *postgresSubscriptionRepository) ListAmendments(ctx context.Context, subID string) ([]domain.SubscriptionAmendment, error) {
	rows, err := r.db.Query(ctx,
		`SELECT id, subscription_id, type, status, effective_at, apply_at_period_end,
		        payload, applied_at, cancelled_at, created_at
		 FROM subscription_amendments
		 WHERE subscription_id = $1
		 ORDER BY created_at DESC`,
		subID,
	)
	if err != nil {
		return nil, err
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
	return amds, rows.Err()
}

func (r *postgresSubscriptionRepository) GetAmendmentStatus(ctx context.Context, amdID, subID string) (string, error) {
	var status string
	err := r.db.QueryRow(ctx,
		`SELECT status FROM subscription_amendments WHERE id=$1 AND subscription_id=$2`,
		amdID, subID,
	).Scan(&status)
	return status, err
}

func (r *postgresSubscriptionRepository) CancelAmendment(ctx context.Context, amdID string) error {
	_, err := r.db.Exec(ctx,
		`UPDATE subscription_amendments SET status='cancelled', cancelled_at=NOW()
		 WHERE id=$1 AND status='scheduled'`,
		amdID,
	)
	return err
}

func (r *postgresSubscriptionRepository) GetDueAmendments(ctx context.Context, limit int) ([]DueAmendmentRow, error) {
	rows, err := r.db.Query(ctx,
		`SELECT id, subscription_id, type, payload
		 FROM subscription_amendments
		 WHERE status = 'scheduled' AND effective_at <= NOW()
		 ORDER BY effective_at ASC
		 LIMIT $1
		 FOR UPDATE SKIP LOCKED`,
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var pending []DueAmendmentRow
	for rows.Next() {
		var row DueAmendmentRow
		if err := rows.Scan(&row.ID, &row.SubID, &row.Type, &row.Payload); err != nil {
			continue
		}
		pending = append(pending, row)
	}
	return pending, rows.Err()
}

func (r *postgresSubscriptionRepository) ApplyAmendment(ctx context.Context, row DueAmendmentRow) error {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	switch row.Type {
	case "plan_change":
		var p struct {
			NewPlanID      string `json:"new_plan_id"`
			NewPlanVersion string `json:"new_plan_version"`
		}
		if err := json.Unmarshal(row.Payload, &p); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`UPDATE subscriptions SET plan_id=$1, plan_version=$2 WHERE id=$3`,
			p.NewPlanID, p.NewPlanVersion, row.SubID,
		); err != nil {
			return err
		}
	case "override_update":
		if _, err := tx.Exec(ctx,
			`UPDATE subscriptions SET overrides=$1 WHERE id=$2`,
			row.Payload, row.SubID,
		); err != nil {
			return err
		}
	case "pause":
		if _, err := tx.Exec(ctx,
			`UPDATE subscriptions SET status='paused' WHERE id=$1`, row.SubID,
		); err != nil {
			return err
		}
	case "resume":
		if _, err := tx.Exec(ctx,
			`UPDATE subscriptions SET status='active' WHERE id=$1`, row.SubID,
		); err != nil {
			return err
		}
	case "cancel":
		if _, err := tx.Exec(ctx,
			`UPDATE subscriptions SET status='cancelled', end_date=NOW() WHERE id=$1`, row.SubID,
		); err != nil {
			return err
		}
	}

	if _, err := tx.Exec(ctx,
		`UPDATE subscription_amendments SET status='applied', applied_at=$1 WHERE id=$2`,
		time.Now().UTC(), row.ID,
	); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Ensure pgx is imported (used in GetByID ErrNoRows checks in service layer).
var _ = pgx.ErrNoRows
