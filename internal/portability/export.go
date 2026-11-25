package portability

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// jsonTable is a table exported whole, as one JSON object per row.
type jsonTable struct {
	kind  string
	query string // takes $1 = project id, returns one jsonb column
}

// The order is the import order: parents before children. Payment methods and
// logos are not exported: payment tokens are encrypted with this instance's
// key and card data is never portable.
var tables = []jsonTable{
	{KindMetric, `SELECT to_jsonb(t) FROM metrics t WHERE t.project_id = $1 ORDER BY t.key`},
	{KindPlan, `SELECT to_jsonb(t) FROM price_plans t WHERE t.project_id = $1 ORDER BY t.id, t.created_at`},
	{KindEntitlement, `SELECT to_jsonb(t) FROM entitlement_definitions t WHERE t.project_id = $1 ORDER BY t.id`},
	{KindCustomer, `SELECT to_jsonb(t) FROM customers t WHERE t.project_id = $1 ORDER BY t.id`},
	{KindSubscription, `SELECT to_jsonb(t) FROM subscriptions t WHERE t.project_id = $1 ORDER BY t.id`},
	{KindAmendment, `SELECT to_jsonb(a) FROM subscription_amendments a
	                  JOIN subscriptions s ON s.id = a.subscription_id WHERE s.project_id = $1 ORDER BY a.id`},
	{KindBudget, `SELECT to_jsonb(t) FROM budgets t WHERE t.project_id = $1 ORDER BY t.id`},
	{KindBudgetAlert, `SELECT to_jsonb(a) FROM budget_alerts a
	                    JOIN budgets b ON b.id = a.budget_id WHERE b.project_id = $1 ORDER BY a.budget_id, a.period_start, a.threshold`},
	{KindWallet, `SELECT to_jsonb(t) FROM wallet_ledger t WHERE t.project_id = $1 ORDER BY t.id`},
	{KindInvoice, `SELECT to_jsonb(t) FROM invoices t WHERE t.project_id = $1 ORDER BY t.created_at, t.id`},
	{KindInvoiceEvent, `SELECT to_jsonb(t) FROM invoice_events t WHERE t.project_id = $1 ORDER BY t.created_at, t.id`},
	{KindCreditNote, `SELECT to_jsonb(t) FROM credit_notes t WHERE t.project_id = $1 ORDER BY t.created_at, t.id`},
	{KindCounter, `SELECT to_jsonb(t) FROM invoice_counters t WHERE t.project_id = $1 ORDER BY t.series`},
}

const eventsQuery = `SELECT to_jsonb(t) FROM events t WHERE t.project_id = $1`

// Export writes the project as a bundle to w. It streams: memory stays flat
// however many events there are. It reads inside one repeatable-read
// transaction, so the file is a consistent snapshot even while ingest runs.
func Export(ctx context.Context, db *pgxpool.Pool, projectID string, w io.Writer) (map[string]int, error) {
	tx, err := db.BeginTx(ctx, txReadOnlyRepeatable)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	bw, err := NewWriter(w, projectID, time.Now())
	if err != nil {
		return nil, err
	}
	for _, t := range append(append([]jsonTable{}, tables...), jsonTable{KindEvent, eventsQuery}) {
		rows, err := tx.Query(ctx, t.query, projectID)
		if err != nil {
			return nil, fmt.Errorf("export %s: %w", t.kind, err)
		}
		for rows.Next() {
			var raw json.RawMessage
			if err := rows.Scan(&raw); err != nil {
				rows.Close()
				return nil, fmt.Errorf("export %s: %w", t.kind, err)
			}
			if err := bw.Add(t.kind, raw); err != nil {
				rows.Close()
				return nil, err
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("export %s: %w", t.kind, err)
		}
	}
	return bw.counts, bw.Close()
}
