package customers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/encryption"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// Handler serves /v1/customers endpoints.
type Handler struct {
	db            *pgxpool.Pool
	log           zerolog.Logger
	encryptionKey string
	audit         *audit.Writer
}

// New creates a Handler from the application container.
func New(app *container.App) *Handler {
	return &Handler{db: app.DB, log: app.Log, encryptionKey: app.Cfg.EncryptionKey, audit: app.Audit}
}

// loadDetail fetches and decrypts a customer by id. Returns (nil, nil) when not found.
func (h *Handler) loadDetail(ctx context.Context, id string) (*domain.CustomerDetail, error) {
	var enc string
	var metaRaw []byte
	var hasLogo bool
	cust := &domain.CustomerDetail{}

	err := h.db.QueryRow(ctx, `
		SELECT
			c.id, c.name, c.billing_provider, c.billing_env, c.billing_enc,
			c.status, COALESCE(c.metadata::text, '{}'), c.currency, c.created_at, c.updated_at,
			EXISTS(SELECT 1 FROM customer_logos cl WHERE cl.customer_id = c.id),
			COUNT(s.id)
		FROM customers c
		LEFT JOIN subscriptions s ON s.customer_id = c.id AND s.status = 'active'
		WHERE c.id = $1
		GROUP BY c.id, c.name, c.billing_provider, c.billing_env, c.billing_enc,
			c.status, c.metadata, c.currency, c.created_at, c.updated_at`, id).Scan(
		&cust.ID, &cust.Name, &cust.BillingProvider, &cust.BillingEnv, &enc,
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

	plaintext, err := encryption.Decrypt(h.encryptionKey, enc)
	if err != nil {
		return nil, fmt.Errorf("decrypt billing credentials: %w", err)
	}
	cust.BillingConfig = buildBillingConfigSummary(cust.BillingProvider, plaintext)

	if hasLogo {
		u := fmt.Sprintf("/customers/%s/logo", cust.ID)
		cust.LogoURL = &u
	}

	// Load payment method display fields (no tokens exposed).
	pm := &domain.PaymentMethod{}
	pmErr := h.db.QueryRow(ctx, `
		SELECT id, customer_id, provider, type,
		       COALESCE(display_brand,''), COALESCE(display_last4,''),
		       COALESCE(display_exp_month,0), COALESCE(display_exp_year,0),
		       is_default, created_at
		FROM payment_methods WHERE customer_id = $1 LIMIT 1`, id).Scan(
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

// Create handles POST /v1/customers.
func (h *Handler) Create(c *fiber.Ctx) error {
	var input domain.CustomerInput
	if !apperr.ReadJSON(c, &input) {
		return nil
	}
	if input.Name == "" {
		return apperr.WriteError(c, fiber.StatusUnprocessableEntity, "VALIDATION_ERROR", "name is required", "name")
	}
	if input.Billing.Provider == "" {
		return apperr.WriteError(c, fiber.StatusUnprocessableEntity, "VALIDATION_ERROR",
			"billing.provider is required", "billing.provider")
	}
	if err := validateBillingCredentials(input.Billing); err != nil {
		return apperr.WriteError(c, fiber.StatusUnprocessableEntity, "VALIDATION_ERROR",
			err.Error(), "billing.credentials")
	}

	id := input.ID
	if id == "" {
		id = "cus_" + idgen.NewULID()
	}

	credsJSON, _ := json.Marshal(input.Billing.Credentials)
	enc, err := encryption.Encrypt(h.encryptionKey, credsJSON)
	if err != nil {
		h.log.Error().Err(err).Msg("encrypt billing credentials")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "encryption failed", "")
	}

	meta := input.Metadata
	if meta == nil {
		meta = map[string]string{}
	}
	metaJSON, _ := json.Marshal(meta)
	billingEnv := billingEnvFromCreds(input.Billing.Credentials)

	ctx := c.UserContext()
	tx, err := h.db.Begin(ctx)
	if err != nil {
		h.log.Error().Err(err).Msg("begin transaction")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	_, err = tx.Exec(ctx,
		`INSERT INTO customers (id, name, billing_provider, billing_env, billing_enc, metadata)
		 VALUES ($1, $2, $3, $4, $5, $6)`,
		id, input.Name, input.Billing.Provider, billingEnv, enc, metaJSON)
	if err != nil {
		if strings.Contains(err.Error(), "unique") || strings.Contains(err.Error(), "duplicate") {
			return apperr.WriteError(c, fiber.StatusConflict, "CONFLICT",
				"customer already exists with that id", "id")
		}
		h.log.Error().Err(err).Msg("create customer")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	if pm := input.PaymentMethod; pm != nil {
		if pm.ProviderPaymentMethod == "" {
			return apperr.WriteError(c, fiber.StatusUnprocessableEntity, "VALIDATION_ERROR",
				"payment_method.provider_payment_method is required", "payment_method.provider_payment_method")
		}
		pmEnc, encErr := encryption.Encrypt(h.encryptionKey, []byte(pm.ProviderPaymentMethod))
		if encErr != nil {
			h.log.Error().Err(encErr).Msg("encrypt payment method token")
			return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "encryption failed", "")
		}
		var custIDEnc string
		if pm.ProviderCustomerID != "" {
			custIDEnc, encErr = encryption.Encrypt(h.encryptionKey, []byte(pm.ProviderCustomerID))
			if encErr != nil {
				h.log.Error().Err(encErr).Msg("encrypt provider customer id")
				return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "encryption failed", "")
			}
		}
		pmID := "pm_" + idgen.NewULID()
		_, err = tx.Exec(ctx, `
			INSERT INTO payment_methods
				(id, customer_id, provider, provider_customer_id_enc, provider_payment_method_enc,
				 type, display_brand, display_last4, display_exp_month, display_exp_year, is_default)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
			pmID, id, pm.Provider,
			nullableString(custIDEnc), pmEnc,
			pm.Type, nullableString(pm.DisplayBrand), nullableString(pm.DisplayLast4),
			nullableInt(pm.DisplayExpMonth), nullableInt(pm.DisplayExpYear),
			pm.IsDefault,
		)
		if err != nil {
			h.log.Error().Err(err).Msg("insert payment method")
			return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
		}
	}

	if err := tx.Commit(ctx); err != nil {
		h.log.Error().Err(err).Msg("commit customer transaction")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	detail, err := h.loadDetail(ctx, id)
	if err != nil || detail == nil {
		h.log.Error().Err(err).Msg("load created customer")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	h.audit.Log("customer.created", "customer", id, map[string]any{
		"name":     input.Name,
		"provider": input.Billing.Provider,
	})
	return apperr.WriteJSON(c, fiber.StatusCreated, detail)
}

// List handles GET /v1/customers.
func (h *Handler) List(c *fiber.Ctx) error {
	limit := 20
	if l := c.Query("limit"); l != "" {
		if n, err := strconv.Atoi(l); err == nil && n > 0 && n <= 100 {
			limit = n
		}
	}
	after := c.Query("after")
	statusFilter := c.Query("status")
	ctx := c.UserContext()

	var totalCount, activeCount int64
	_ = h.db.QueryRow(ctx,
		`SELECT COUNT(*), COUNT(*) FILTER (WHERE status = 'active') FROM customers`,
	).Scan(&totalCount, &activeCount)

	whereArgs := []any{}
	whereClauses := []string{}
	argIdx := 1

	if after != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("c.id > $%d", argIdx))
		whereArgs = append(whereArgs, after)
		argIdx++
	}
	if statusFilter != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("c.status = $%d", argIdx))
		whereArgs = append(whereArgs, statusFilter)
		argIdx++
	}

	whereClause := ""
	if len(whereClauses) > 0 {
		whereClause = "WHERE " + strings.Join(whereClauses, " AND ")
	}

	whereArgs = append(whereArgs, limit+1)
	query := fmt.Sprintf(`
		SELECT
			c.id, c.name, c.billing_provider, c.billing_env,
			c.status, COALESCE(c.metadata::text, '{}'), c.currency, c.created_at, c.updated_at,
			EXISTS(SELECT 1 FROM customer_logos cl WHERE cl.customer_id = c.id),
			COUNT(s.id)
		FROM customers c
		LEFT JOIN subscriptions s ON s.customer_id = c.id AND s.status = 'active'
		%s
		GROUP BY c.id, c.name, c.billing_provider, c.billing_env,
			c.status, c.metadata, c.currency, c.created_at, c.updated_at
		ORDER BY c.id ASC
		LIMIT $%d`, whereClause, argIdx)

	rows, err := h.db.Query(ctx, query, whereArgs...)
	if err != nil {
		h.log.Error().Err(err).Msg("list customers")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	defer rows.Close()

	customers := make([]domain.Customer, 0, limit)
	for rows.Next() {
		var cust domain.Customer
		var metaRaw []byte
		var hasLogo bool
		if err := rows.Scan(
			&cust.ID, &cust.Name, &cust.BillingProvider, &cust.BillingEnv,
			&cust.Status, &metaRaw, &cust.Currency, &cust.CreatedAt, &cust.UpdatedAt,
			&hasLogo, &cust.SubscriptionCount,
		); err != nil {
			h.log.Error().Err(err).Msg("scan customer row")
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
		h.log.Error().Err(err).Msg("iterate customer rows")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	hasMore := len(customers) > limit
	if hasMore {
		customers = customers[:limit]
	}
	var nextCursor *string
	if hasMore && len(customers) > 0 {
		last := customers[len(customers)-1].ID
		nextCursor = &last
	}

	return apperr.WriteJSON(c, fiber.StatusOK, domain.CustomerListResponse{
		Customers: customers,
		Pagination: domain.CursorPagination{
			NextCursor: nextCursor,
			HasMore:    hasMore,
			Limit:      limit,
		},
		Meta: domain.CustomerListMeta{
			Total:       totalCount,
			ActiveCount: activeCount,
		},
	})
}

// Get handles GET /v1/customers/:id.
func (h *Handler) Get(c *fiber.Ctx) error {
	id := c.Params("id")
	ctx := c.UserContext()
	detail, err := h.loadDetail(ctx, id)
	if err != nil {
		h.log.Error().Err(err).Str("id", id).Msg("get customer")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	if detail == nil {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "customer not found", "id")
	}
	return apperr.WriteJSON(c, fiber.StatusOK, detail)
}

// Update handles PATCH /v1/customers/:id.
func (h *Handler) Update(c *fiber.Ctx) error {
	id := c.Params("id")
	var patch domain.CustomerPatch
	if !apperr.ReadJSON(c, &patch) {
		return nil
	}
	ctx := c.UserContext()

	var currentStatus string
	err := h.db.QueryRow(ctx, `SELECT status FROM customers WHERE id = $1`, id).Scan(&currentStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "customer not found", "id")
	}
	if err != nil {
		h.log.Error().Err(err).Msg("get customer for patch")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	if patch.Status != nil && *patch.Status != currentStatus {
		if err := validateStatusTransition(currentStatus, *patch.Status); err != nil {
			return apperr.WriteError(c, fiber.StatusUnprocessableEntity, "INVALID_STATUS_TRANSITION",
				err.Error(), "status")
		}
	}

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
	if patch.Billing != nil {
		if err := validateBillingCredentials(*patch.Billing); err != nil {
			return apperr.WriteError(c, fiber.StatusUnprocessableEntity, "VALIDATION_ERROR",
				err.Error(), "billing.credentials")
		}
		credsJSON, _ := json.Marshal(patch.Billing.Credentials)
		enc, err := encryption.Encrypt(h.encryptionKey, credsJSON)
		if err != nil {
			h.log.Error().Err(err).Msg("encrypt billing credentials")
			return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "encryption failed", "")
		}
		billingEnv := billingEnvFromCreds(patch.Billing.Credentials)
		setClauses = append(setClauses, fmt.Sprintf("billing_provider = $%d", argIdx))
		args = append(args, patch.Billing.Provider)
		argIdx++
		setClauses = append(setClauses, fmt.Sprintf("billing_env = $%d", argIdx))
		args = append(args, billingEnv)
		argIdx++
		setClauses = append(setClauses, fmt.Sprintf("billing_enc = $%d", argIdx))
		args = append(args, enc)
		argIdx++
	}

	args = append(args, id)
	query := fmt.Sprintf(`UPDATE customers SET %s WHERE id = $%d`,
		strings.Join(setClauses, ", "), argIdx)
	if _, err := h.db.Exec(ctx, query, args...); err != nil {
		h.log.Error().Err(err).Msg("update customer")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	detail, err := h.loadDetail(ctx, id)
	if err != nil || detail == nil {
		h.log.Error().Err(err).Msg("load updated customer")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	if patch.Status != nil && *patch.Status != currentStatus {
		h.audit.Log("customer.status_changed", "customer", id, map[string]any{
			"from": currentStatus,
			"to":   *patch.Status,
		})
	} else {
		h.audit.Log("customer.updated", "customer", id, nil)
	}
	return apperr.WriteJSON(c, fiber.StatusOK, detail)
}

// Delete handles DELETE /v1/customers/:id.
func (h *Handler) Delete(c *fiber.Ctx) error {
	id := c.Params("id")
	ctx := c.UserContext()
	tag, err := h.db.Exec(ctx, `DELETE FROM customers WHERE id = $1`, id)
	if err != nil {
		h.log.Error().Err(err).Msg("delete customer")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	if tag.RowsAffected() == 0 {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "customer not found", "id")
	}
	h.audit.Log("customer.deleted", "customer", id, nil)
	return c.SendStatus(fiber.StatusNoContent)
}

// UpsertPaymentMethod handles POST /v1/customers/:id/payment-methods.
// Replaces the customer's payment method atomically — deletes existing, inserts new.
func (h *Handler) UpsertPaymentMethod(c *fiber.Ctx) error {
	id := c.Params("id")
	var pm domain.PaymentMethodInput
	if !apperr.ReadJSON(c, &pm) {
		return nil
	}
	if pm.ProviderPaymentMethod == "" {
		return apperr.WriteError(c, fiber.StatusUnprocessableEntity, "VALIDATION_ERROR",
			"provider_payment_method is required", "provider_payment_method")
	}

	ctx := c.UserContext()

	var exists bool
	_ = h.db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM customers WHERE id = $1)`, id).Scan(&exists)
	if !exists {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "customer not found", "id")
	}

	pmEnc, err := encryption.Encrypt(h.encryptionKey, []byte(pm.ProviderPaymentMethod))
	if err != nil {
		h.log.Error().Err(err).Msg("encrypt payment method token")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "encryption failed", "")
	}
	var custIDEnc string
	if pm.ProviderCustomerID != "" {
		custIDEnc, err = encryption.Encrypt(h.encryptionKey, []byte(pm.ProviderCustomerID))
		if err != nil {
			h.log.Error().Err(err).Msg("encrypt provider customer id")
			return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "encryption failed", "")
		}
	}

	tx, err := h.db.Begin(ctx)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	if _, err := tx.Exec(ctx, `DELETE FROM payment_methods WHERE customer_id = $1`, id); err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	pmID := "pm_" + idgen.NewULID()
	if _, err := tx.Exec(ctx, `
		INSERT INTO payment_methods
			(id, customer_id, provider, provider_customer_id_enc, provider_payment_method_enc,
			 type, display_brand, display_last4, display_exp_month, display_exp_year, is_default)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
		pmID, id, pm.Provider,
		nullableString(custIDEnc), pmEnc,
		pm.Type, nullableString(pm.DisplayBrand), nullableString(pm.DisplayLast4),
		nullableInt(pm.DisplayExpMonth), nullableInt(pm.DisplayExpYear),
		pm.IsDefault,
	); err != nil {
		h.log.Error().Err(err).Msg("upsert payment method")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	if err := tx.Commit(ctx); err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	var result domain.PaymentMethod
	_ = h.db.QueryRow(ctx, `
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
	h.audit.Log("customer.payment_method_replaced", "customer", id, map[string]any{
		"provider": pm.Provider,
		"type":     pm.Type,
	})
	return apperr.WriteJSON(c, fiber.StatusOK, result)
}

// ReplaceBilling handles POST /v1/customers/:id/billing.
func (h *Handler) ReplaceBilling(c *fiber.Ctx) error {
	id := c.Params("id")
	var input domain.BillingCredentialsInput
	if !apperr.ReadJSON(c, &input) {
		return nil
	}
	if input.Provider == "" {
		return apperr.WriteError(c, fiber.StatusUnprocessableEntity, "VALIDATION_ERROR",
			"provider is required", "provider")
	}
	if err := validateBillingCredentials(input); err != nil {
		return apperr.WriteError(c, fiber.StatusUnprocessableEntity, "VALIDATION_ERROR",
			err.Error(), "credentials")
	}

	ctx := c.UserContext()
	var exists bool
	_ = h.db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM customers WHERE id = $1)`, id).Scan(&exists)
	if !exists {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "customer not found", "id")
	}

	credsJSON, _ := json.Marshal(input.Credentials)
	enc, err := encryption.Encrypt(h.encryptionKey, credsJSON)
	if err != nil {
		h.log.Error().Err(err).Msg("encrypt billing credentials")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR", "encryption failed", "")
	}
	billingEnv := billingEnvFromCreds(input.Credentials)

	if _, err := h.db.Exec(ctx,
		`UPDATE customers SET billing_provider=$1, billing_env=$2, billing_enc=$3, updated_at=NOW() WHERE id=$4`,
		input.Provider, billingEnv, enc, id); err != nil {
		h.log.Error().Err(err).Msg("replace customer billing")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	detail, err := h.loadDetail(ctx, id)
	if err != nil || detail == nil {
		h.log.Error().Err(err).Msg("load customer after billing replace")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	h.audit.Log("customer.billing_replaced", "customer", id, map[string]any{
		"provider": input.Provider,
	})
	return apperr.WriteJSON(c, fiber.StatusOK, detail)
}

// UploadLogo handles PUT /v1/customers/:id/logo.
func (h *Handler) UploadLogo(c *fiber.Ctx) error {
	id := c.Params("id")
	ctx := c.UserContext()

	var exists bool
	_ = h.db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM customers WHERE id = $1)`, id).Scan(&exists)
	if !exists {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "customer not found", "id")
	}

	fh, err := c.FormFile("logo")
	if err != nil {
		return apperr.WriteError(c, fiber.StatusBadRequest, "VALIDATION_ERROR",
			"multipart field 'logo' is required", "logo")
	}

	const maxLogoSize = 2 * 1024 * 1024
	if fh.Size > maxLogoSize {
		return apperr.WriteError(c, fiber.StatusRequestEntityTooLarge, "FILE_TOO_LARGE",
			"logo must be <= 2 MB", "logo")
	}

	ct := fh.Header.Get("Content-Type")
	if ct == "" {
		ct = "image/png"
	}
	allowed := map[string]bool{
		"image/png": true, "image/jpeg": true, "image/gif": true,
		"image/webp": true, "image/svg+xml": true,
	}
	if !allowed[ct] {
		return apperr.WriteError(c, fiber.StatusUnprocessableEntity, "VALIDATION_ERROR",
			"content-type must be image/png, image/jpeg, image/gif, image/webp, or image/svg+xml", "logo")
	}

	f, err := fh.Open()
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"failed to open uploaded file", "")
	}
	defer f.Close()

	data, err := io.ReadAll(f)
	if err != nil {
		return apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
			"failed to read uploaded file", "")
	}

	_, err = h.db.Exec(ctx, `
		INSERT INTO customer_logos (customer_id, content_type, data, uploaded_at)
		VALUES ($1, $2, $3, NOW())
		ON CONFLICT (customer_id) DO UPDATE
			SET content_type = EXCLUDED.content_type,
			    data = EXCLUDED.data,
			    uploaded_at = NOW()`,
		id, ct, data)
	if err != nil {
		h.log.Error().Err(err).Msg("upsert customer logo")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}

	h.audit.Log("customer.logo_uploaded", "customer", id, nil)
	logoURL := fmt.Sprintf("/customers/%s/logo", id)
	return apperr.WriteJSON(c, fiber.StatusOK, domain.CustomerLogoResponse{LogoURL: logoURL})
}

// DeleteLogo handles DELETE /v1/customers/:id/logo.
func (h *Handler) DeleteLogo(c *fiber.Ctx) error {
	id := c.Params("id")
	ctx := c.UserContext()
	tag, err := h.db.Exec(ctx, `DELETE FROM customer_logos WHERE customer_id = $1`, id)
	if err != nil {
		h.log.Error().Err(err).Msg("delete customer logo")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	if tag.RowsAffected() == 0 {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "no logo found for this customer", "id")
	}
	h.audit.Log("customer.logo_deleted", "customer", id, nil)
	return c.SendStatus(fiber.StatusNoContent)
}

// ServeLogo handles GET /customers/:id/logo — public, no auth required.
func (h *Handler) ServeLogo(c *fiber.Ctx) error {
	id := c.Params("id")
	ctx := c.UserContext()
	var contentType string
	var data []byte
	err := h.db.QueryRow(ctx,
		`SELECT content_type, data FROM customer_logos WHERE customer_id = $1`, id).
		Scan(&contentType, &data)
	if errors.Is(err, pgx.ErrNoRows) {
		return apperr.WriteError(c, fiber.StatusNotFound, "NOT_FOUND", "no logo found", "id")
	}
	if err != nil {
		h.log.Error().Err(err).Msg("serve customer logo")
		return apperr.WriteError(c, fiber.StatusInternalServerError, "DB_ERROR", "database error", "")
	}
	c.Set("Content-Type", contentType)
	c.Set("Cache-Control", "public, max-age=86400")
	return c.Send(data)
}
