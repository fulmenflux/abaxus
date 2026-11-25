// Package creditnotes corrects issued invoices. An invoice is never edited: a
// credit note with its own gapless number says how much of it is cancelled.
// Credit notes carry no money movement; refunding a customer is separate.
package creditnotes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
)

// Errors a caller can act on.
var (
	ErrInvoiceNotFound = errors.New("invoice not found")
	ErrNotCreditable   = errors.New("this invoice cannot be credited")
	ErrExceeds         = errors.New("the credit is larger than what is left of the invoice")
	ErrNotFound        = errors.New("credit note not found")
)

// SeriesCreditNote is the counter series of credit note numbers.
const SeriesCreditNote = "credit_note"

// FormatNumber is the printed form of the nth credit note.
func FormatNumber(n int64) string { return fmt.Sprintf("CN-%06d", n) }

// Service creates and reads credit notes.
type Service struct{ db *pgxpool.Pool }

// NewService creates a Service.
func NewService(db *pgxpool.Pool) *Service { return &Service{db: db} }

func project(ctx context.Context) string {
	if p := middleware.ProjectIDFromContext(ctx); p != "" {
		return p
	}
	return "proj_default"
}

func round2(d decimal.Decimal) decimal.Decimal { return d.Round(2) }

// invoiceNet is the invoice's net amount as e-invoices state it: the sum of
// its lines, each rounded to two decimals.
func invoiceNet(lines []domain.LineItem) decimal.Decimal {
	sum := decimal.Zero
	for _, l := range lines {
		sum = sum.Add(round2(l.Amount))
	}
	return sum
}

// Create issues a credit note against an invoice. With no amount the whole
// remaining invoice is credited line by line; with an amount that much (net of
// VAT) is credited as one line. The invoice row is locked, so two credit notes
// cannot together credit more than the invoice. A fully credited invoice is
// marked void.
func (s *Service) Create(ctx context.Context, invoiceID string, in domain.CreditNoteInput) (domain.CreditNote, error) {
	var cn domain.CreditNote
	reason := strings.TrimSpace(in.Reason)
	if reason == "" {
		return cn, errors.New("reason is required")
	}
	var amount decimal.Decimal
	partial := strings.TrimSpace(in.Amount) != ""
	if partial {
		var err error
		if amount, err = decimal.NewFromString(strings.TrimSpace(in.Amount)); err != nil || !amount.IsPositive() {
			return cn, errors.New("amount must be a number greater than zero")
		}
		amount = round2(amount)
	}

	pid := project(ctx)
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return cn, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var (
		number, status, customer, currency string
		billings                           json.RawMessage
		periodStart, periodEnd             time.Time
	)
	err = tx.QueryRow(ctx, `
		SELECT COALESCE(number,''), status, customer_id, currency, billings, period_start, period_end
		  FROM invoices WHERE id = $1 AND project_id = $2 FOR UPDATE`, invoiceID, pid).
		Scan(&number, &status, &customer, &currency, &billings, &periodStart, &periodEnd)
	if errors.Is(err, pgx.ErrNoRows) {
		return cn, ErrInvoiceNotFound
	}
	if err != nil {
		return cn, err
	}
	if number == "" || status == "archived" || status == "void" {
		return cn, fmt.Errorf("%w: it is %s", ErrNotCreditable, orNone(status, number))
	}

	var bs []domain.InvoiceSubscriptionBilling
	if err := json.Unmarshal(billings, &bs); err != nil {
		return cn, err
	}
	var invLines []domain.LineItem
	for _, b := range bs {
		invLines = append(invLines, b.LineItems...)
	}
	net := invoiceNet(invLines)

	var credited decimal.Decimal
	if err := tx.QueryRow(ctx, `SELECT COALESCE(sum(net_amount),0) FROM credit_notes WHERE invoice_id = $1`, invoiceID).Scan(&credited); err != nil {
		return cn, err
	}
	left := net.Sub(credited)
	if !left.IsPositive() {
		return cn, fmt.Errorf("%w: it is already fully credited", ErrNotCreditable)
	}

	var lines []domain.LineItem
	switch {
	case partial && amount.GreaterThan(left):
		return cn, fmt.Errorf("%w (%s left)", ErrExceeds, left.String())
	case partial:
		lines = []domain.LineItem{{ChargeKey: "correction", Quantity: decimal.NewFromInt(1), UnitAmount: amount, Amount: amount}}
	case credited.IsPositive():
		return cn, fmt.Errorf("%w: part of it is credited already, give an amount (%s left)", ErrNotCreditable, left.String())
	default:
		for _, l := range invLines {
			l.Amount = round2(l.Amount)
			lines = append(lines, l)
		}
		amount = net
	}

	var n int64
	if err := tx.QueryRow(ctx, `
		INSERT INTO invoice_counters (project_id, series, next_value) VALUES ($1, $2, 2)
		ON CONFLICT (project_id, series) DO UPDATE SET next_value = invoice_counters.next_value + 1
		RETURNING next_value - 1`, pid, SeriesCreditNote).Scan(&n); err != nil {
		return cn, err
	}
	linesJSON, _ := json.Marshal(lines)
	cn = domain.CreditNote{
		ID: "cn_" + idgen.NewULID(), Number: FormatNumber(n), InvoiceID: invoiceID, InvoiceNumber: number,
		CustomerID: customer, Reason: reason, Currency: currency, PeriodStart: periodStart, PeriodEnd: periodEnd,
		Lines: lines, NetAmount: amount,
	}
	if err := tx.QueryRow(ctx, `
		INSERT INTO credit_notes (id, project_id, number, invoice_id, customer_id, reason, currency, period_start, period_end, lines, net_amount)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) RETURNING created_at`,
		cn.ID, pid, cn.Number, invoiceID, customer, reason, currency, cn.PeriodStart, cn.PeriodEnd, linesJSON, amount).
		Scan(&cn.CreatedAt); err != nil {
		return cn, err
	}
	if credited.Add(amount).GreaterThanOrEqual(net) {
		if _, err := tx.Exec(ctx, `UPDATE invoices SET status = 'void' WHERE id = $1`, invoiceID); err != nil {
			return cn, err
		}
	}
	return cn, tx.Commit(ctx)
}

func orNone(status, number string) string {
	if number == "" {
		return "not issued"
	}
	return status
}

const selectNote = `SELECT id, number, invoice_id, (SELECT COALESCE(number,'') FROM invoices i WHERE i.id = c.invoice_id),
	customer_id, reason, currency, period_start, period_end, lines, net_amount, created_at FROM credit_notes c`

func scan(r pgx.Row) (domain.CreditNote, error) {
	var cn domain.CreditNote
	var lines []byte
	if err := r.Scan(&cn.ID, &cn.Number, &cn.InvoiceID, &cn.InvoiceNumber, &cn.CustomerID, &cn.Reason, &cn.Currency,
		&cn.PeriodStart, &cn.PeriodEnd, &lines, &cn.NetAmount, &cn.CreatedAt); err != nil {
		return cn, err
	}
	return cn, json.Unmarshal(lines, &cn.Lines)
}

// Get returns one credit note of the project.
func (s *Service) Get(ctx context.Context, id string) (domain.CreditNote, error) {
	cn, err := scan(s.db.QueryRow(ctx, selectNote+` WHERE c.id = $1 AND c.project_id = $2`, id, project(ctx)))
	if errors.Is(err, pgx.ErrNoRows) {
		return cn, ErrNotFound
	}
	return cn, err
}

// ListForInvoice returns the credit notes of an invoice, oldest first.
func (s *Service) ListForInvoice(ctx context.Context, invoiceID string) ([]domain.CreditNote, error) {
	rows, err := s.db.Query(ctx, selectNote+` WHERE c.invoice_id = $1 AND c.project_id = $2 ORDER BY c.created_at, c.id`, invoiceID, project(ctx))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []domain.CreditNote{}
	for rows.Next() {
		cn, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, cn)
	}
	return out, rows.Err()
}
