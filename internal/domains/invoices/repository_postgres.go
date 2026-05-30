package invoices

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type postgresInvoiceRepository struct {
	db *pgxpool.Pool
}

// NewPostgresRepository returns an InvoiceRepository backed by PostgreSQL.
func NewPostgresRepository(db *pgxpool.Pool) InvoiceRepository {
	return &postgresInvoiceRepository{db: db}
}

const invoiceSelectCols = `id, customer_id, period_start, period_end, currency, total_amount, status, source, billings, created_at`

func (r *postgresInvoiceRepository) GetByID(ctx context.Context, id string) (domain.Invoice, error) {
	row := r.db.QueryRow(ctx,
		`SELECT `+invoiceSelectCols+` FROM invoices WHERE id = $1`, id)
	return scanInvoice(row)
}

func (r *postgresInvoiceRepository) GetByIdempotencyKey(ctx context.Context, key string) (domain.Invoice, error) {
	row := r.db.QueryRow(ctx,
		`SELECT `+invoiceSelectCols+` FROM invoices WHERE idempotency_key = $1`, key)
	return scanInvoice(row)
}

func (r *postgresInvoiceRepository) List(ctx context.Context, f InvoiceListFilter) ([]domain.Invoice, error) {
	query := `SELECT ` + invoiceSelectCols + ` FROM invoices WHERE 1=1`
	args := []any{}
	argIdx := 1

	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		query += fmt.Sprintf(` AND project_id = $%d`, argIdx)
		args = append(args, pid)
		argIdx++
	}
	if f.CustomerID != "" {
		query += fmt.Sprintf(` AND customer_id = $%d`, argIdx)
		args = append(args, f.CustomerID)
		argIdx++
	}
	switch f.StatusFilter {
	case "all":
		// no status clause
	case "":
		query += fmt.Sprintf(` AND status != $%d`, argIdx)
		args = append(args, "archived")
		argIdx++
	default:
		query += fmt.Sprintf(` AND status = $%d`, argIdx)
		args = append(args, f.StatusFilter)
		argIdx++
	}
	_ = argIdx
	query += ` ORDER BY created_at DESC`

	rows, err := r.db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []domain.Invoice
	for rows.Next() {
		inv, err := scanInvoice(rows)
		if err != nil {
			continue
		}
		list = append(list, inv)
	}
	return list, rows.Err()
}

func (r *postgresInvoiceRepository) Insert(ctx context.Context, inp InvoiceInsertInput) (domain.Invoice, error) {
	billingsJSON, _ := json.Marshal(inp.Billings)
	invID := "inv_" + idgen.NewULID()
	now := time.Now().UTC()

	projectID := middleware.ProjectIDFromContext(ctx)
	if projectID == "" {
		projectID = "proj_default"
	}
	_, err := r.db.Exec(ctx,
		`INSERT INTO invoices
		   (id, customer_id, period_start, period_end, currency, total_amount, status, source, billings, created_at, idempotency_key, project_id)
		 VALUES ($1,$2,$3,$4,$5,$6,'issued',$7,$8,$9,$10,$11)
		 ON CONFLICT (idempotency_key) DO NOTHING`,
		invID, inp.CustomerID, inp.PeriodStart, inp.PeriodEnd,
		inp.Currency, inp.Total, inp.Source, billingsJSON, now, inp.IdempotencyKey, projectID,
	)
	if err != nil {
		return domain.Invoice{}, err
	}

	billings := inp.Billings
	if billings == nil {
		billings = []domain.InvoiceSubscriptionBilling{}
	}
	return domain.Invoice{
		ID:          invID,
		CustomerID:  inp.CustomerID,
		PeriodStart: inp.PeriodStart,
		PeriodEnd:   inp.PeriodEnd,
		Currency:    inp.Currency,
		TotalAmount: inp.Total,
		Status:      "issued",
		Source:      inp.Source,
		Billings:    billings,
		CreatedAt:   now,
	}, nil
}

func (r *postgresInvoiceRepository) UpdateStatus(ctx context.Context, id, status string) error {
	_, err := r.db.Exec(ctx, `UPDATE invoices SET status = $1 WHERE id = $2`, status, id)
	return err
}

func (r *postgresInvoiceRepository) GetForCharge(ctx context.Context, id string) (InvoiceForCharge, error) {
	var inv InvoiceForCharge
	err := r.db.QueryRow(ctx,
		`SELECT customer_id, total_amount, currency, status FROM invoices WHERE id = $1`, id).
		Scan(&inv.CustomerID, &inv.TotalAmount, &inv.Currency, &inv.Status)
	return inv, err
}

func (r *postgresInvoiceRepository) GetCustomerID(ctx context.Context, invoiceID string) (string, error) {
	var id string
	err := r.db.QueryRow(ctx, `SELECT customer_id FROM invoices WHERE id = $1`, invoiceID).Scan(&id)
	return id, err
}

func (r *postgresInvoiceRepository) GetCustomerName(ctx context.Context, customerID string) string {
	var name string
	_ = r.db.QueryRow(ctx, `SELECT name FROM customers WHERE id = $1`, customerID).Scan(&name)
	return name
}

func (r *postgresInvoiceRepository) ExistsInvoice(ctx context.Context, id string) (bool, error) {
	var exists bool
	err := r.db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM invoices WHERE id=$1)`, id).Scan(&exists)
	return exists, err
}

func (r *postgresInvoiceRepository) LogEvent(ctx context.Context, invoiceID, eventType, actor string, meta any) error {
	metaJSON, _ := json.Marshal(meta)
	_, err := r.db.Exec(ctx,
		`INSERT INTO invoice_events (id, invoice_id, type, actor, metadata, created_at)
		 VALUES ($1, $2, $3, $4, $5, NOW())`,
		"iev_"+idgen.NewULID(), invoiceID, eventType, actor, metaJSON,
	)
	return err
}

func (r *postgresInvoiceRepository) ListEvents(ctx context.Context, invoiceID string) ([]domain.InvoiceEvent, error) {
	rows, err := r.db.Query(ctx,
		`SELECT id, invoice_id, type, actor, metadata, created_at
		 FROM invoice_events WHERE invoice_id = $1 ORDER BY created_at ASC`, invoiceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var events []domain.InvoiceEvent
	for rows.Next() {
		var ev domain.InvoiceEvent
		if err := rows.Scan(&ev.ID, &ev.InvoiceID, &ev.Type, &ev.Actor, &ev.Metadata, &ev.CreatedAt); err != nil {
			continue
		}
		events = append(events, ev)
	}
	return events, rows.Err()
}

func (r *postgresInvoiceRepository) GetLastInvoicePeriodEnd(ctx context.Context, customerID string) (time.Time, bool, error) {
	var t time.Time
	err := r.db.QueryRow(ctx,
		`SELECT period_end FROM invoices WHERE customer_id = $1 ORDER BY period_end DESC LIMIT 1`,
		customerID).Scan(&t)
	if err == pgx.ErrNoRows {
		return time.Time{}, false, nil
	}
	return t, err == nil, err
}

func (r *postgresInvoiceRepository) GetSubscriptionStartDate(ctx context.Context, subID string) (time.Time, error) {
	var t time.Time
	err := r.db.QueryRow(ctx, `SELECT start_date FROM subscriptions WHERE id = $1`, subID).Scan(&t)
	return t, err
}

func (r *postgresInvoiceRepository) ListActiveCustomerIDs(ctx context.Context) ([]string, error) {
	rows, err := r.db.Query(ctx, `SELECT id FROM customers WHERE status = 'active'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err == nil {
			ids = append(ids, id)
		}
	}
	return ids, rows.Err()
}

func (r *postgresInvoiceRepository) HasOutstandingIssuedInvoice(ctx context.Context, customerID string) (bool, error) {
	var exists bool
	err := r.db.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM invoices WHERE customer_id = $1 AND status = 'issued')`,
		customerID).Scan(&exists)
	return exists, err
}

func (r *postgresInvoiceRepository) ListActiveSubscriptionIDsForCustomer(ctx context.Context, customerID string) ([]string, error) {
	rows, err := r.db.Query(ctx,
		`SELECT id FROM subscriptions WHERE customer_id = $1 AND status = 'active'`, customerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err == nil {
			ids = append(ids, id)
		}
	}
	return ids, rows.Err()
}

// ── internal helpers ──────────────────────────────────────────────────────────

type rowScanner interface {
	Scan(dest ...any) error
}

func scanInvoice(row rowScanner) (domain.Invoice, error) {
	var inv domain.Invoice
	var billingsJSON json.RawMessage
	err := row.Scan(
		&inv.ID, &inv.CustomerID,
		&inv.PeriodStart, &inv.PeriodEnd,
		&inv.Currency, &inv.TotalAmount,
		&inv.Status, &inv.Source,
		&billingsJSON, &inv.CreatedAt,
	)
	if err != nil {
		return inv, err
	}
	_ = json.Unmarshal(billingsJSON, &inv.Billings)
	if inv.Billings == nil {
		inv.Billings = []domain.InvoiceSubscriptionBilling{}
	}
	return inv, nil
}

func (r *postgresInvoiceRepository) ListActiveSubscriptionsForAutoInvoicing(ctx context.Context) ([]ActiveSubscriptionRow, error) {
	rows, err := r.db.Query(ctx,
		`SELECT id, customer_id, start_date, end_date FROM subscriptions WHERE status = 'active'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var subs []ActiveSubscriptionRow
	for rows.Next() {
		var s ActiveSubscriptionRow
		if err := rows.Scan(&s.ID, &s.CustomerID, &s.StartDate, &s.EndDate); err != nil {
			continue
		}
		subs = append(subs, s)
	}
	return subs, rows.Err()
}