// Package wallets holds prepaid credit balances. A balance is the sum of an
// append-only ledger; grants add, debits subtract, corrections are new rows.
// A trigger on the ledger keeps that sum in wallet_balances, so reading a
// balance does not depend on how long the ledger is.
// Debits are serialised per customer, so concurrent debits can never take a
// balance below zero.
package wallets

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
)

// ErrInsufficient means a debit is larger than the balance.
var ErrInsufficient = errors.New("insufficient balance")

// ErrReferenceReused means a reference was used before with a different amount.
var ErrReferenceReused = errors.New("reference already used with a different amount")

// ErrCustomerNotFound means the customer does not exist in the project, so no wallet can be read or opened.
var ErrCustomerNotFound = errors.New("customer not found")

// ErrCurrency means the wallet already holds another currency.
var ErrCurrency = errors.New("wallet holds a different currency")

// Entry is one ledger row.
type Entry struct {
	ID        int64           `json:"id"`
	Kind      string          `json:"kind"`
	Amount    decimal.Decimal `json:"amount"`
	Currency  string          `json:"currency"`
	Reference string          `json:"reference,omitempty"`
	Note      string          `json:"note,omitempty"`
	CreatedAt time.Time       `json:"created_at"`
}

// Wallet is a customer's balance and recent ledger.
type Wallet struct {
	CustomerID string          `json:"customer_id"`
	Currency   string          `json:"currency"`
	Balance    decimal.Decimal `json:"balance"`
	Entries    []Entry         `json:"entries"`
}

// Posting is a request to add or remove credit.
type Posting struct {
	Amount    decimal.Decimal // positive
	Currency  string          // grant only; empty keeps the wallet's currency
	Reference string
	Note      string
}

// Service reads and writes wallets.
type Service struct{ db *pgxpool.Pool }

// NewService creates a Service.
func NewService(db *pgxpool.Pool) *Service { return &Service{db: db} }

func project(ctx context.Context) string {
	if p := middleware.ProjectIDFromContext(ctx); p != "" {
		return p
	}
	return "proj_default"
}

func (s *Service) customerExists(ctx context.Context, customerID string) error {
	var ok bool
	if err := s.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM customers WHERE id = $1 AND project_id = $2)`,
		customerID, project(ctx)).Scan(&ok); err != nil {
		return err
	}
	if !ok {
		return ErrCustomerNotFound
	}
	return nil
}

// Balance returns the balance and currency. exists is false when the customer
// has no ledger rows, so callers can tell "no wallet" from "empty wallet".
func (s *Service) Balance(ctx context.Context, customerID string) (bal decimal.Decimal, currency string, exists bool, err error) {
	return readBalance(ctx, s.db, project(ctx), customerID)
}

// readBalance is a primary-key read of the running balance. No row means the
// ledger has no entries for the customer.
func readBalance(ctx context.Context, q interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}, pid, customerID string) (bal decimal.Decimal, currency string, exists bool, err error) {
	err = q.QueryRow(ctx, `SELECT balance, currency FROM wallet_balances WHERE project_id = $1 AND customer_id = $2`,
		pid, customerID).Scan(&bal, &currency)
	if errors.Is(err, pgx.ErrNoRows) {
		return decimal.Zero, "", false, nil
	}
	return bal, currency, err == nil, err
}

// Get returns the wallet with its latest entries.
func (s *Service) Get(ctx context.Context, customerID string, limit int) (Wallet, error) {
	w := Wallet{CustomerID: customerID, Entries: []Entry{}}
	var exists bool
	var err error
	if err = s.customerExists(ctx, customerID); err != nil {
		return w, err
	}
	if w.Balance, w.Currency, exists, err = s.Balance(ctx, customerID); err != nil {
		return w, err
	}
	if !exists {
		return w, nil
	}
	rows, err := s.db.Query(ctx, `
		SELECT id, kind, amount, currency, COALESCE(reference,''), COALESCE(note,''), created_at
		  FROM wallet_ledger WHERE project_id = $1 AND customer_id = $2 ORDER BY id DESC LIMIT $3`,
		project(ctx), customerID, limit)
	if err != nil {
		return w, err
	}
	defer rows.Close()
	for rows.Next() {
		var e Entry
		if err := rows.Scan(&e.ID, &e.Kind, &e.Amount, &e.Currency, &e.Reference, &e.Note, &e.CreatedAt); err != nil {
			return w, err
		}
		w.Entries = append(w.Entries, e)
	}
	return w, rows.Err()
}

// Grant adds credit. idempotent is true when the same reference and amount
// was already posted: nothing is added again.
func (s *Service) Grant(ctx context.Context, customerID string, p Posting) (e Entry, idempotent bool, err error) {
	return s.post(ctx, customerID, "grant", p.Amount, p)
}

// Debit removes credit and fails with ErrInsufficient when the balance is smaller.
func (s *Service) Debit(ctx context.Context, customerID string, p Posting) (e Entry, idempotent bool, err error) {
	return s.post(ctx, customerID, "debit", p.Amount.Neg(), p)
}

func (s *Service) post(ctx context.Context, customerID, kind string, signed decimal.Decimal, p Posting) (Entry, bool, error) {
	var out Entry
	if !p.Amount.IsPositive() {
		return out, false, fmt.Errorf("amount must be greater than zero")
	}
	if err := s.customerExists(ctx, customerID); err != nil {
		return out, false, err
	}
	pid := project(ctx)
	tx, err := s.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return out, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// One lock per wallet for the length of this transaction.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, pid+"/"+customerID); err != nil {
		return out, false, err
	}

	if p.Reference != "" {
		err := tx.QueryRow(ctx, `
			SELECT id, kind, amount, currency, COALESCE(reference,''), COALESCE(note,''), created_at
			  FROM wallet_ledger WHERE project_id = $1 AND customer_id = $2 AND reference = $3`,
			pid, customerID, p.Reference).Scan(&out.ID, &out.Kind, &out.Amount, &out.Currency, &out.Reference, &out.Note, &out.CreatedAt)
		if err == nil {
			if !out.Amount.Equal(signed) {
				return Entry{}, false, ErrReferenceReused
			}
			return out, true, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return out, false, err
		}
	}

	// The advisory lock serialises this wallet's postings, so the balance read
	// here is the one the insert below builds on.
	bal, cur, exists, err := readBalance(ctx, tx, pid, customerID)
	if err != nil {
		return out, false, err
	}
	currency := p.Currency
	switch {
	case exists && currency != "" && currency != cur:
		return out, false, ErrCurrency
	case exists:
		currency = cur
	case currency == "":
		currency = "EUR"
	}
	if signed.IsNegative() && bal.Add(signed).IsNegative() {
		return out, false, ErrInsufficient
	}

	var ref, note any
	if p.Reference != "" {
		ref = p.Reference
	}
	if p.Note != "" {
		note = p.Note
	}
	err = tx.QueryRow(ctx, `
		INSERT INTO wallet_ledger (project_id, customer_id, kind, amount, currency, reference, note)
		VALUES ($1,$2,$3,$4,$5,$6,$7)
		RETURNING id, kind, amount, currency, COALESCE(reference,''), COALESCE(note,''), created_at`,
		pid, customerID, kind, signed, currency, ref, note).
		Scan(&out.ID, &out.Kind, &out.Amount, &out.Currency, &out.Reference, &out.Note, &out.CreatedAt)
	if err != nil {
		return out, false, err
	}
	return out, false, tx.Commit(ctx)
}

// EntryByReference finds a ledger entry by its reference.
func (s *Service) EntryByReference(ctx context.Context, customerID, reference string) (Entry, bool, error) {
	var e Entry
	err := s.db.QueryRow(ctx, `
		SELECT id, kind, amount, currency, COALESCE(reference,''), COALESCE(note,''), created_at
		  FROM wallet_ledger WHERE project_id = $1 AND customer_id = $2 AND reference = $3`,
		project(ctx), customerID, reference).Scan(&e.ID, &e.Kind, &e.Amount, &e.Currency, &e.Reference, &e.Note, &e.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return e, false, nil
	}
	return e, err == nil, err
}
