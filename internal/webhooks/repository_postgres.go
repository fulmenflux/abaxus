package webhooks

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/jackc/pgx/v5/pgxpool"
)

type postgresRepository struct {
	db *pgxpool.Pool
}

// NewPostgresRepository returns a WebhookRepository backed by PostgreSQL.
func NewPostgresRepository(db *pgxpool.Pool) WebhookRepository {
	return &postgresRepository{db: db}
}

func (r *postgresRepository) InsertSubscription(ctx context.Context, projectID string, sub domain.WebhookSubscription, secretEnc string) error {
	_, err := r.db.Exec(ctx,
		`INSERT INTO webhook_subscriptions (id, project_id, url, secret_enc, event_types, active)
		 VALUES ($1,$2,$3,$4,$5,$6)`,
		sub.ID, projectID, sub.URL, secretEnc, sub.EventTypes, sub.Active,
	)
	return err
}

func (r *postgresRepository) ListSubscriptions(ctx context.Context, projectID string) ([]domain.WebhookSubscription, error) {
	rows, err := r.db.Query(ctx,
		`SELECT id, url, event_types, active, created_at FROM webhook_subscriptions
		 WHERE project_id = $1 ORDER BY created_at DESC`, projectID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []domain.WebhookSubscription
	for rows.Next() {
		var s domain.WebhookSubscription
		if err := rows.Scan(&s.ID, &s.URL, &s.EventTypes, &s.Active, &s.CreatedAt); err != nil {
			continue
		}
		items = append(items, s)
	}
	return items, rows.Err()
}

func (r *postgresRepository) DeleteSubscription(ctx context.Context, projectID, id string) (bool, error) {
	tag, err := r.db.Exec(ctx,
		`DELETE FROM webhook_subscriptions WHERE id = $1 AND project_id = $2`, id, projectID)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (r *postgresRepository) ListDeliveries(ctx context.Context, subscriptionID string, limit int) ([]domain.WebhookDelivery, error) {
	rows, err := r.db.Query(ctx,
		`SELECT id, subscription_id, event_type, status, attempt_count, max_attempts,
		        last_error, created_at, delivered_at
		 FROM webhook_deliveries WHERE subscription_id = $1 ORDER BY id DESC LIMIT $2`,
		subscriptionID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []domain.WebhookDelivery
	for rows.Next() {
		var d domain.WebhookDelivery
		if err := rows.Scan(&d.ID, &d.SubscriptionID, &d.EventType, &d.Status, &d.AttemptCount,
			&d.MaxAttempts, &d.LastError, &d.CreatedAt, &d.DeliveredAt); err != nil {
			continue
		}
		items = append(items, d)
	}
	return items, rows.Err()
}

func (r *postgresRepository) EnqueueDeliveries(ctx context.Context, projectID, eventType string, payload []byte) (int64, error) {
	tag, err := r.db.Exec(ctx,
		`INSERT INTO webhook_deliveries (subscription_id, event_type, payload)
		 SELECT id, $2, $3 FROM webhook_subscriptions
		 WHERE project_id = $1 AND active
		   AND ($2 = ANY(event_types) OR '*' = ANY(event_types))`,
		projectID, eventType, payload,
	)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func (r *postgresRepository) ClaimDueDeliveries(ctx context.Context, n int) ([]DeliveryClaim, error) {
	rows, err := r.db.Query(ctx,
		`WITH claimed AS (
		     UPDATE webhook_deliveries
		     SET status = 'processing'
		     WHERE id IN (
		         SELECT id FROM webhook_deliveries
		         WHERE status = 'pending' AND next_attempt_at <= NOW()
		         ORDER BY id
		         LIMIT $1
		         FOR UPDATE SKIP LOCKED
		     )
		     RETURNING id, subscription_id, event_type, payload, attempt_count, max_attempts
		 )
		 SELECT c.id, c.subscription_id, s.url, s.secret_enc, c.event_type, c.payload,
		        c.attempt_count, c.max_attempts
		 FROM claimed c JOIN webhook_subscriptions s ON s.id = c.subscription_id`,
		n,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var claims []DeliveryClaim
	for rows.Next() {
		var d DeliveryClaim
		if err := rows.Scan(&d.ID, &d.SubscriptionID, &d.URL, &d.SecretEnc, &d.EventType,
			&d.Payload, &d.AttemptCount, &d.MaxAttempts); err != nil {
			continue
		}
		claims = append(claims, d)
	}
	return claims, rows.Err()
}

func (r *postgresRepository) MarkDelivered(ctx context.Context, id int64) error {
	_, err := r.db.Exec(ctx,
		`UPDATE webhook_deliveries SET status = 'delivered', delivered_at = NOW() WHERE id = $1`, id)
	return err
}

func (r *postgresRepository) MarkFailed(ctx context.Context, id int64, nextAttemptAt time.Time, lastErr string, deadLetter bool) error {
	status := "pending"
	if deadLetter {
		status = "dead_letter"
	}
	_, err := r.db.Exec(ctx,
		`UPDATE webhook_deliveries
		 SET status = $2, attempt_count = attempt_count + 1, next_attempt_at = $3, last_error = $4
		 WHERE id = $1`,
		id, status, nextAttemptAt, lastErr,
	)
	return err
}
