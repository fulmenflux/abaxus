package invoices

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/abaxus/abaxus-api/internal/projectctx"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
)

type postgresInvoiceRepository struct {
	db *pgxpool.Pool
}

// NewPostgresRepository returns an InvoiceRepository backed by PostgreSQL.
func NewPostgresRepository(db *pgxpool.Pool) InvoiceRepository {
	return &postgresInvoiceRepository{db: db}
}

const invoiceSelectCols = `id, COALESCE(number,''), credit_applied, customer_id, period_start, period_end, currency, total_amount, status, source, billings, created_at`

func (r *postgresInvoiceRepository) GetByID(ctx context.Context, id string) (domain.Invoice, error) {
	q, args := `SELECT `+invoiceSelectCols+` FROM invoices WHERE id = $1`, []any{id}
	if pid := middleware.ProjectIDFromContext(ctx); pid != "" {
		q += ` AND project_id = $2`
		args = append(args, pid)
	}
	return scanInvoice(r.db.QueryRow(ctx, q, args...))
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
	number, err := r.insertNumbered(ctx, invID, projectID, now, inp, billingsJSON)
	if err != nil {
		return domain.Invoice{}, err
	}

	billings := inp.Billings
	if billings == nil {
		billings = []domain.InvoiceSubscriptionBilling{}
	}
	return domain.Invoice{
		ID:          invID,
		Number:      number,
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
	_ = r.db.QueryRow(ctx, `SELECT name FROM customers WHERE id = $1 AND ($2 = '' OR project_id = $2)`, customerID, projectctx.From(ctx)).Scan(&name)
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
		`SELECT period_end FROM invoices WHERE customer_id = $1 AND ($2 = '' OR project_id = $2) ORDER BY period_end DESC LIMIT 1`,
		customerID, projectctx.From(ctx)).Scan(&t)
	if err == pgx.ErrNoRows {
		return time.Time{}, false, nil
	}
	return t, err == nil, err
}

func (r *postgresInvoiceRepository) GetSubscriptionStartDate(ctx context.Context, subID string) (time.Time, error) {
	var t time.Time
	err := r.db.QueryRow(ctx, `SELECT start_date FROM subscriptions WHERE id = $1 AND ($2 = '' OR project_id = $2)`, subID, projectctx.From(ctx)).Scan(&t)
	return t, err
}

func (r *postgresInvoiceRepository) ListActiveCustomerIDs(ctx context.Context) ([]string, error) {
	rows, err := r.db.Query(ctx, `SELECT id FROM customers WHERE status = 'active' AND ($1 = '' OR project_id = $1)`, projectctx.From(ctx))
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
		`SELECT EXISTS(SELECT 1 FROM invoices WHERE customer_id = $1 AND status = 'issued' AND ($2 = '' OR project_id = $2))`,
		customerID, projectctx.From(ctx)).Scan(&exists)
	return exists, err
}

func (r *postgresInvoiceRepository) ListActiveSubscriptionIDsForCustomer(ctx context.Context, customerID string) ([]string, error) {
	rows, err := r.db.Query(ctx,
		`SELECT id FROM subscriptions WHERE customer_id = $1 AND status = 'active' AND ($2 = '' OR project_id = $2)`, customerID, projectctx.From(ctx))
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

// idempotencyKeyChunk bounds the array sent per statement.
const idempotencyKeyChunk = 5000

func (r *postgresInvoiceRepository) ExistingIdempotencyKeys(ctx context.Context, keys []string) (map[string]bool, error) {
	found := make(map[string]bool)
	for start := 0; start < len(keys); start += idempotencyKeyChunk {
		chunk := keys[start:min(start+idempotencyKeyChunk, len(keys))]
		rows, err := r.db.Query(ctx, `SELECT idempotency_key FROM invoices WHERE idempotency_key = ANY($1)`, chunk)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var k string
			if err := rows.Scan(&k); err != nil {
				rows.Close()
				return nil, err
			}
			found[k] = true
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return found, nil
}

func (r *postgresInvoiceRepository) BulkInvoicingInputs(ctx context.Context) (BulkInputs, error) {
	in := BulkInputs{
		OutstandingIssued: map[string]bool{},
		Subscriptions:     map[string][]SubscriptionStart{},
		LastPeriodEnd:     map[string]time.Time{},
	}
	project := projectctx.From(ctx)

	rows, err := r.db.Query(ctx,
		`SELECT DISTINCT customer_id FROM invoices WHERE status = 'issued' AND ($1 = '' OR project_id = $1)`, project)
	if err != nil {
		return in, err
	}
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			rows.Close()
			return in, err
		}
		in.OutstandingIssued[c] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return in, err
	}

	// ctid order is the order the per-customer query returned rows in (an
	// index scan returns equal keys in heap order), and it decides the order
	// of the billings on an invoice.
	rows, err = r.db.Query(ctx,
		`SELECT customer_id, id, start_date FROM subscriptions
		  WHERE status = 'active' AND ($1 = '' OR project_id = $1)
		  ORDER BY customer_id, ctid`, project)
	if err != nil {
		return in, err
	}
	for rows.Next() {
		var c string
		var s SubscriptionStart
		if err := rows.Scan(&c, &s.ID, &s.StartDate); err != nil {
			rows.Close()
			return in, err
		}
		in.Subscriptions[c] = append(in.Subscriptions[c], s)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return in, err
	}

	rows, err = r.db.Query(ctx,
		`SELECT customer_id, max(period_end) FROM invoices WHERE ($1 = '' OR project_id = $1) GROUP BY customer_id`, project)
	if err != nil {
		return in, err
	}
	for rows.Next() {
		var c string
		var t time.Time
		if err := rows.Scan(&c, &t); err != nil {
			rows.Close()
			return in, err
		}
		in.LastPeriodEnd[c] = t
	}
	rows.Close()
	return in, rows.Err()
}

// ── internal helpers ──────────────────────────────────────────────────────────

type rowScanner interface {
	Scan(dest ...any) error
}

func scanInvoice(row rowScanner) (domain.Invoice, error) {
	var inv domain.Invoice
	var billingsJSON json.RawMessage
	err := row.Scan(
		&inv.ID, &inv.Number, &inv.CreditApplied, &inv.CustomerID,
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
		`SELECT id, customer_id, start_date, end_date, project_id FROM subscriptions WHERE status = 'active'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var subs []ActiveSubscriptionRow
	for rows.Next() {
		var s ActiveSubscriptionRow
		if err := rows.Scan(&s.ID, &s.CustomerID, &s.StartDate, &s.EndDate, &s.ProjectID); err != nil {
			continue
		}
		subs = append(subs, s)
	}
	return subs, rows.Err()
}

// insertNumbered inserts the invoice and gives it the next number of the
// project's series in one transaction. The counter row is locked until commit,
// so numbers are handed out one at a time with no gaps: a failed or duplicate
// insert rolls the counter back with it. When the idempotency key already
// exists nothing is inserted and no number is used; number is then "".
func (r *postgresInvoiceRepository) insertNumbered(ctx context.Context, invID, projectID string, now time.Time,
	inp InvoiceInsertInput, billingsJSON []byte) (string, error) {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx,
		`INSERT INTO invoices
		   (id, customer_id, period_start, period_end, currency, total_amount, status, source, billings, created_at, idempotency_key, project_id)
		 VALUES ($1,$2,$3,$4,$5,$6,'issued',$7,$8,$9,$10,$11)
		 ON CONFLICT (idempotency_key) DO NOTHING`,
		invID, inp.CustomerID, inp.PeriodStart, inp.PeriodEnd,
		inp.Currency, inp.Total, inp.Source, billingsJSON, now, inp.IdempotencyKey, projectID,
	)
	if err != nil {
		return "", err
	}
	if tag.RowsAffected() == 0 {
		return "", nil
	}

	var n int64
	if err := tx.QueryRow(ctx, `
		INSERT INTO invoice_counters (project_id, series, next_value) VALUES ($1, 'invoice', 2)
		ON CONFLICT (project_id, series) DO UPDATE SET next_value = invoice_counters.next_value + 1
		RETURNING next_value - 1`, projectID).Scan(&n); err != nil {
		return "", err
	}
	number := FormatInvoiceNumber(n)
	if _, err := tx.Exec(ctx, `UPDATE invoices SET number = $2 WHERE id = $1`, invID, number); err != nil {
		return "", err
	}
	return number, tx.Commit(ctx)
}

// FormatInvoiceNumber is the printed form of the nth number in the series.
func FormatInvoiceNumber(n int64) string { return fmt.Sprintf("INV-%06d", n) }

func (r *postgresInvoiceRepository) CreditState(ctx context.Context, invoiceID string) (decimal.Decimal, int, error) {
	var applied decimal.Decimal
	var attempt int
	err := r.db.QueryRow(ctx, `SELECT credit_applied, credit_attempt FROM invoices WHERE id = $1`, invoiceID).Scan(&applied, &attempt)
	return applied, attempt, err
}

func (r *postgresInvoiceRepository) SetCredit(ctx context.Context, invoiceID string, applied decimal.Decimal, attempt int) error {
	_, err := r.db.Exec(ctx, `UPDATE invoices SET credit_applied = $2, credit_attempt = $3 WHERE id = $1`, invoiceID, applied, attempt)
	return err
}
