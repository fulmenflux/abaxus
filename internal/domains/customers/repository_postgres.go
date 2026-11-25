package customers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type postgresCustomerRepository struct {
	db *pgxpool.Pool
}

// NewPostgresRepository returns a CustomerRepository backed by PostgreSQL.
func NewPostgresRepository(db *pgxpool.Pool) CustomerRepository {
	return &postgresCustomerRepository{db: db}
}

// scopeOrDefault is the project that owns rows written by this request.
func scopeOrDefault(ctx context.Context) string {
	if p := middleware.ProjectIDFromContext(ctx); p != "" {
		return p
	}
	return "proj_default"
}

func (r *postgresCustomerRepository) Get(ctx context.Context, id string) (*domain.CustomerDetail, error) {
	return r.loadDetail(ctx, id)
}

func (r *postgresCustomerRepository) loadDetail(ctx context.Context, id string) (*domain.CustomerDetail, error) {
	projectID := middleware.ProjectIDFromContext(ctx)
	var metaRaw []byte
	var hasLogo bool
	cust := &domain.CustomerDetail{}

	q := `
		SELECT
			c.id, c.name, c.billing_provider,
			c.status, COALESCE(c.metadata::text, '{}'), c.currency, c.created_at, c.updated_at,
			EXISTS(SELECT 1 FROM customer_logos cl WHERE cl.customer_id = c.id AND cl.project_id = c.project_id),
			COUNT(s.id)
		FROM customers c
		LEFT JOIN subscriptions s ON s.customer_id = c.id AND s.project_id = c.project_id AND s.status = 'active'
		WHERE c.id = $1`
	args := []any{id}
	if projectID != "" {
		q += ` AND c.project_id = $2`
		args = append(args, projectID)
	}
	q += ` GROUP BY c.project_id, c.id, c.name, c.billing_provider,
		c.status, c.metadata, c.currency, c.created_at, c.updated_at`

	err := r.db.QueryRow(ctx, q, args...).Scan(
		&cust.ID, &cust.Name, &cust.BillingProvider,
		&cust.Status, &metaRaw, &cust.Currency, &cust.CreatedAt, &cust.UpdatedAt,
		&hasLogo, &cust.SubscriptionCount,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	if len(metaRaw) > 0 {
		_ = json.Unmarshal(metaRaw, &cust.Metadata)
	}
	if cust.Metadata == nil {
		cust.Metadata = map[string]string{}
	}
	if hasLogo {
		u := fmt.Sprintf("/customers/%s/logo", cust.ID)
		cust.LogoURL = &u
	}

	pm := &domain.PaymentMethod{}
	pmErr := r.db.QueryRow(ctx, `
		SELECT id, customer_id, provider, type,
		       COALESCE(display_brand,''), COALESCE(display_last4,''),
		       COALESCE(display_exp_month,0), COALESCE(display_exp_year,0),
		       is_default, created_at
		FROM payment_methods WHERE customer_id = $1 AND ($2 = '' OR project_id = $2) LIMIT 1`, id, projectID).Scan(
		&pm.ID, &pm.CustomerID, &pm.Provider, &pm.Type,
		&pm.DisplayBrand, &pm.DisplayLast4,
		&pm.DisplayExpMonth, &pm.DisplayExpYear,
		&pm.IsDefault, &pm.CreatedAt,
	)
	if pmErr == nil {
		cust.PaymentMethod = pm
	}
	return cust, nil
}

func (r *postgresCustomerRepository) Create(ctx context.Context, input domain.CustomerInput) (*domain.CustomerDetail, error) {
	id := input.ID
	if id == "" {
		id = "cus_" + idgen.NewULID()
	}
	meta := input.Metadata
	if meta == nil {
		meta = map[string]string{}
	}
	metaJSON, _ := json.Marshal(meta)

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	projectID := middleware.ProjectIDFromContext(ctx)
	if projectID == "" {
		projectID = "proj_default"
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO customers (id, name, billing_provider, metadata, project_id) VALUES ($1, $2, $3, $4, $5)`,
		id, input.Name, input.BillingProvider, metaJSON, projectID)
	if err != nil {
		return nil, err
	}

	if pm := input.PaymentMethod; pm != nil {
		pmID := "pm_" + idgen.NewULID()
		_, err = tx.Exec(ctx, `
			INSERT INTO payment_methods
				(id, customer_id, provider, provider_customer_id_enc, provider_payment_method_enc,
				 type, display_brand, display_last4, display_exp_month, display_exp_year, is_default, project_id)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
			pmID, id, pm.Provider,
			nullableString(pm.ProviderCustomerID), pm.ProviderPaymentMethod,
			pm.Type, nullableString(pm.DisplayBrand), nullableString(pm.DisplayLast4),
			nullableInt(pm.DisplayExpMonth), nullableInt(pm.DisplayExpYear),
			pm.IsDefault, projectID,
		)
		if err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return r.loadDetail(ctx, id)
}

func (r *postgresCustomerRepository) List(ctx context.Context, f CustomerListFilter) (domain.CustomerListResponse, error) {
	projectID := middleware.ProjectIDFromContext(ctx)

	var totalCount, activeCount int64
	countQ := `SELECT COUNT(*), COUNT(*) FILTER (WHERE status = 'active') FROM customers`
	countArgs := []any{}
	if projectID != "" {
		countQ += ` WHERE project_id = $1`
		countArgs = append(countArgs, projectID)
	}
	_ = r.db.QueryRow(ctx, countQ, countArgs...).Scan(&totalCount, &activeCount)

	whereArgs := []any{}
	whereClauses := []string{}
	argIdx := 1

	if projectID != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("c.project_id = $%d", argIdx))
		whereArgs = append(whereArgs, projectID)
		argIdx++
	}
	if f.After != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("c.id > $%d", argIdx))
		whereArgs = append(whereArgs, f.After)
		argIdx++
	}
	if f.Status != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("c.status = $%d", argIdx))
		whereArgs = append(whereArgs, f.Status)
		argIdx++
	}

	whereClause := ""
	if len(whereClauses) > 0 {
		whereClause = "WHERE " + strings.Join(whereClauses, " AND ")
	}

	whereArgs = append(whereArgs, f.Limit+1)
	query := fmt.Sprintf(`
		SELECT
			c.id, c.name, c.billing_provider,
			c.status, COALESCE(c.metadata::text, '{}'), c.currency, c.created_at, c.updated_at,
			EXISTS(SELECT 1 FROM customer_logos cl WHERE cl.customer_id = c.id AND cl.project_id = c.project_id),
			COUNT(s.id)
		FROM customers c
		LEFT JOIN subscriptions s ON s.customer_id = c.id AND s.project_id = c.project_id AND s.status = 'active'
		%s
		GROUP BY c.project_id, c.id, c.name, c.billing_provider,
			c.status, c.metadata, c.currency, c.created_at, c.updated_at
		ORDER BY c.id ASC, c.project_id ASC
		LIMIT $%d`, whereClause, argIdx)

	rows, err := r.db.Query(ctx, query, whereArgs...)
	if err != nil {
		return domain.CustomerListResponse{}, err
	}
	defer rows.Close()

	customers := make([]domain.Customer, 0, f.Limit)
	for rows.Next() {
		var cust domain.Customer
		var metaRaw []byte
		var hasLogo bool
		if err := rows.Scan(
			&cust.ID, &cust.Name, &cust.BillingProvider,
			&cust.Status, &metaRaw, &cust.Currency, &cust.CreatedAt, &cust.UpdatedAt,
			&hasLogo, &cust.SubscriptionCount,
		); err != nil {
			continue
		}
		if len(metaRaw) > 0 {
			_ = json.Unmarshal(metaRaw, &cust.Metadata)
		}
		if cust.Metadata == nil {
			cust.Metadata = map[string]string{}
		}
		if hasLogo {
			u := fmt.Sprintf("/customers/%s/logo", cust.ID)
			cust.LogoURL = &u
		}
		customers = append(customers, cust)
	}
	if err := rows.Err(); err != nil {
		return domain.CustomerListResponse{}, err
	}

	hasMore := len(customers) > f.Limit
	if hasMore {
		customers = customers[:f.Limit]
	}
	var nextCursor *string
	if hasMore && len(customers) > 0 {
		last := customers[len(customers)-1].ID
		nextCursor = &last
	}

	return domain.CustomerListResponse{
		Customers: customers,
		Pagination: domain.CursorPagination{
			NextCursor: nextCursor,
			HasMore:    hasMore,
			Limit:      f.Limit,
		},
		Meta: domain.CustomerListMeta{
			Total:       totalCount,
			ActiveCount: activeCount,
		},
	}, nil
}

func (r *postgresCustomerRepository) Update(ctx context.Context, id string, patch domain.CustomerPatch) (*domain.CustomerDetail, error) {
	setClauses := []string{"updated_at = NOW()"}
	args := []any{}
	argIdx := 1

	if patch.Name != nil {
		setClauses = append(setClauses, fmt.Sprintf("name = $%d", argIdx))
		args = append(args, *patch.Name)
		argIdx++
	}
	if patch.Status != nil {
		setClauses = append(setClauses, fmt.Sprintf("status = $%d", argIdx))
		args = append(args, *patch.Status)
		argIdx++
	}
	if patch.Metadata != nil {
		metaJSON, _ := json.Marshal(patch.Metadata)
		setClauses = append(setClauses, fmt.Sprintf("metadata = $%d", argIdx))
		args = append(args, metaJSON)
		argIdx++
	}
	if patch.BillingProvider != nil {
		setClauses = append(setClauses, fmt.Sprintf("billing_provider = $%d", argIdx))
		args = append(args, *patch.BillingProvider)
		argIdx++
	}

	args = append(args, id)
	q := fmt.Sprintf(`UPDATE customers SET %s WHERE id = $%d`, strings.Join(setClauses, ", "), argIdx)
	argIdx++
	projectID := middleware.ProjectIDFromContext(ctx)
	if projectID != "" {
		q += fmt.Sprintf(` AND project_id = $%d`, argIdx)
		args = append(args, projectID)
	}
	query := q
	if _, err := r.db.Exec(ctx, query, args...); err != nil {
		return nil, err
	}
	return r.loadDetail(ctx, id)
}

func (r *postgresCustomerRepository) Delete(ctx context.Context, id string) (bool, error) {
	q := `DELETE FROM customers WHERE id = $1`
	args := []any{id}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		q += ` AND project_id = $2`
		args = append(args, pid)
	}
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	// The children are removed here: customer ids are only unique within a project, so a foreign key
	// to customers(id) cannot cascade.
	pid := middleware.ProjectIDFromContext(ctx)
	for _, child := range []string{"payment_methods", "customer_logos"} {
		if _, err := tx.Exec(ctx, `DELETE FROM `+child+` WHERE customer_id = $1 AND ($2 = '' OR project_id = $2)`, id, pid); err != nil {
			return false, err
		}
	}
	tag, err := tx.Exec(ctx, q, args...)
	if err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (r *postgresCustomerRepository) UpsertPaymentMethod(ctx context.Context, customerID string, rec paymentMethodRecord) (*domain.PaymentMethod, error) {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	if _, err := tx.Exec(ctx, `DELETE FROM payment_methods WHERE customer_id = $1 AND project_id = $2`, customerID, scopeOrDefault(ctx)); err != nil {
		return nil, err
	}

	pmID := "pm_" + idgen.NewULID()
	if _, err := tx.Exec(ctx, `
		INSERT INTO payment_methods
			(id, customer_id, provider, provider_customer_id_enc, provider_payment_method_enc,
			 type, display_brand, display_last4, display_exp_month, display_exp_year, is_default, project_id)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
		pmID, customerID, rec.Provider,
		nullableString(rec.ProviderCustomerIDEnc), rec.ProviderPaymentMethodEnc,
		rec.Type, nullableString(rec.DisplayBrand), nullableString(rec.DisplayLast4),
		nullableInt(rec.DisplayExpMonth), nullableInt(rec.DisplayExpYear),
		rec.IsDefault, scopeOrDefault(ctx),
	); err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}

	var result domain.PaymentMethod
	_ = r.db.QueryRow(ctx, `
		SELECT id, customer_id, provider, type,
		       COALESCE(display_brand,''), COALESCE(display_last4,''),
		       COALESCE(display_exp_month,0), COALESCE(display_exp_year,0),
		       is_default, created_at
		FROM payment_methods WHERE id = $1`, pmID).Scan(
		&result.ID, &result.CustomerID, &result.Provider, &result.Type,
		&result.DisplayBrand, &result.DisplayLast4,
		&result.DisplayExpMonth, &result.DisplayExpYear,
		&result.IsDefault, &result.CreatedAt,
	)
	return &result, nil
}

func (r *postgresCustomerRepository) ExistsCustomer(ctx context.Context, id string) (bool, error) {
	q := `SELECT EXISTS(SELECT 1 FROM customers WHERE id = $1`
	args := []any{id}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		q += ` AND project_id = $2`
		args = append(args, pid)
	}
	q += `)`
	var exists bool
	err := r.db.QueryRow(ctx, q, args...).Scan(&exists)
	return exists, err
}

func (r *postgresCustomerRepository) UpsertLogo(ctx context.Context, id, contentType string, data []byte) error {
	_, err := r.db.Exec(ctx, `
		INSERT INTO customer_logos (customer_id, content_type, data, uploaded_at, project_id)
		VALUES ($1, $2, $3, NOW(), $4)
		ON CONFLICT (project_id, customer_id) DO UPDATE
			SET content_type = EXCLUDED.content_type,
			    data = EXCLUDED.data,
			    uploaded_at = NOW()`,
		id, contentType, data, scopeOrDefault(ctx))
	return err
}

func (r *postgresCustomerRepository) DeleteLogo(ctx context.Context, id string) (bool, error) {
	tag, err := r.db.Exec(ctx, `DELETE FROM customer_logos WHERE customer_id = $1 AND project_id = $2`, id, scopeOrDefault(ctx))
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (r *postgresCustomerRepository) GetLogo(ctx context.Context, id string) (string, []byte, error) {
	var contentType string
	var data []byte
	err := r.db.QueryRow(ctx,
		`SELECT content_type, data FROM customer_logos WHERE customer_id = $1 AND ($2 = '' OR project_id = $2)
		 ORDER BY uploaded_at DESC LIMIT 1`, id, middleware.ProjectIDFromContext(ctx)).
		Scan(&contentType, &data)
	return contentType, data, err
}
