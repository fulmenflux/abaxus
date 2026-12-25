package portability

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/events"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
)

const eventBatch = 2000

// Check is one verification after import.
type Check struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail,omitempty"`
}

// KindResult says how many records of a kind were new and how many already existed.
type KindResult struct {
	Added   int `json:"added"`
	Existed int `json:"existed"`
}

// Report is what an import did, or would do on a dry run.
type Report struct {
	DryRun    bool                  `json:"dry_run"`
	Committed bool                  `json:"committed"`
	Source    string                `json:"source_project"`
	Target    string                `json:"target_project"`
	Kinds     map[string]KindResult `json:"kinds"`
	Checks    []Check               `json:"checks"`
}

// OK is true when every check passed.
func (r Report) OK() bool {
	for _, c := range r.Checks {
		if !c.OK {
			return false
		}
	}
	return true
}

// ErrTargetMissing means the project to import into does not exist.
var ErrTargetMissing = errors.New("target project does not exist")

// ErrVerification means a check failed, so nothing was committed.
var ErrVerification = errors.New("verification failed, nothing was imported")

// Import loads a verified bundle into targetProject in one transaction.
//
// Existing rows are kept, so running it twice is safe. Events keep their
// (source, id) identity and go through the same write as live ingest, so
// each is counted once and a later re-send of the same event is a duplicate.
// Budgets that already alerted at the source do not alert again (their alert
// history comes with them). On a dry run everything runs and is then rolled
// back, so the report is exactly what a real import would produce.
func Import(ctx context.Context, db *pgxpool.Pool, targetProject string, b *Bundle, dryRun bool) (Report, error) {
	rep := Report{DryRun: dryRun, Source: b.Header.SourceProject, Target: targetProject, Kinds: map[string]KindResult{}}

	tx, err := db.Begin(ctx)
	if err != nil {
		return rep, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM projects WHERE id = $1)`, targetProject).Scan(&exists); err != nil {
		return rep, err
	}
	if !exists {
		return rep, fmt.Errorf("%w: %s", ErrTargetMissing, targetProject)
	}

	walletHad := map[string]bool{} // customers whose wallet already had entries
	var evBatch []domain.Event
	bump := func(kind string, added bool) {
		r := rep.Kinds[kind]
		if added {
			r.Added++
		} else {
			r.Existed++
		}
		rep.Kinds[kind] = r
	}
	flush := func() error {
		if len(evBatch) == 0 {
			return nil
		}
		res, err := eventstore.NewPostgres(nil).WriteBatch(ctx, tx, evBatch, eventstore.WriteLive)
		if err != nil {
			return fmt.Errorf("import events: %w", err)
		}
		r := rep.Kinds[KindEvent]
		r.Added += res.Inserted
		r.Existed += res.Duplicates + len(res.Conflicts)
		rep.Kinds[KindEvent] = r
		if len(res.Conflicts) > 0 {
			return fmt.Errorf("import events: %d events share an id with different content already in the target (first: %s)",
				len(res.Conflicts), res.Conflicts[0].EventID)
		}
		evBatch = evBatch[:0]
		return nil
	}
	// Ledger rows are written in batches, not one statement each: the
	// running balance is maintained per statement, so a batch updates each
	// wallet's balance once.
	var walletBatch []json.RawMessage
	flushWallets := func() error {
		if len(walletBatch) == 0 {
			return nil
		}
		raw, err := json.Marshal(walletBatch)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO wallet_ledger (project_id, customer_id, kind, amount, currency, reference, note, created_at)
			SELECT $2::text, r.customer_id, r.kind, r.amount, r.currency, r.reference, r.note, r.created_at
			  FROM jsonb_array_elements($1::jsonb) WITH ORDINALITY AS e(row, n),
			       LATERAL jsonb_populate_record(NULL::wallet_ledger, e.row) AS r
			 ORDER BY e.n`, string(raw), targetProject); err != nil {
			return fmt.Errorf("import wallet ledger: %w", err)
		}
		walletBatch = walletBatch[:0]
		return nil
	}

	// One Seq for the whole bundle: events keep the bundle's order in seq,
	// which breaks ties between equal event times (aggregation "last").
	ids := idgen.AcquireSeq()
	defer ids.Release()
	for _, rec := range b.Records {
		switch rec.Kind {
		case KindEvent:
			ev, err := decodeEvent(rec.Data, targetProject, ids)
			if err != nil {
				return rep, err
			}
			evBatch = append(evBatch, ev)
			if len(evBatch) >= eventBatch {
				if err := flush(); err != nil {
					return rep, err
				}
			}
		case KindWallet:
			add, err := walletRowToAdd(ctx, tx, rec.Data, targetProject, walletHad)
			if err != nil {
				return rep, err
			}
			bump(rec.Kind, add)
			if add {
				walletBatch = append(walletBatch, rec.Data)
				if len(walletBatch) >= eventBatch {
					if err := flushWallets(); err != nil {
						return rep, err
					}
				}
			}
		case KindCounter:
			added, err := importCounter(ctx, tx, rec.Data, targetProject)
			if err != nil {
				return rep, err
			}
			bump(rec.Kind, added)
		default:
			sql, withProject, ok := genericInsert(rec.Kind)
			if !ok {
				return rep, fmt.Errorf("bundle has a record kind this version does not know: %q", rec.Kind)
			}
			args := []any{string(rec.Data)}
			if withProject {
				args = append(args, targetProject)
			}
			tag, err := tx.Exec(ctx, sql, args...)
			if err != nil {
				return rep, fmt.Errorf("import %s: %w", rec.Kind, err)
			}
			bump(rec.Kind, tag.RowsAffected() == 1)
		}
	}
	if err := flush(); err != nil {
		return rep, err
	}
	if err := flushWallets(); err != nil {
		return rep, err
	}

	rep.Checks, err = verify(ctx, tx, targetProject, b, rep, walletHad)
	if err != nil {
		return rep, err
	}
	if !rep.OK() {
		return rep, ErrVerification
	}
	if dryRun {
		return rep, nil // deferred rollback
	}
	if err := tx.Commit(ctx); err != nil {
		return rep, err
	}
	rep.Committed = true
	return rep, nil
}

// genericInsert returns the statement that loads one JSON row into its table.
// The table name comes from a fixed list, never from the bundle.
func genericInsert(kind string) (sql string, withProject bool, ok bool) {
	table := map[string]string{
		KindMetric: "metrics", KindPlan: "price_plans", KindEntitlement: "entitlement_definitions",
		KindCustomer: "customers", KindSubscription: "subscriptions", KindAmendment: "subscription_amendments",
		KindBudget: "budgets", KindBudgetAlert: "budget_alerts", KindInvoice: "invoices", KindInvoiceEvent: "invoice_events", KindCreditNote: "credit_notes",
	}[kind]
	if table == "" {
		return "", false, false
	}
	scoped := kind != KindAmendment && kind != KindBudgetAlert // these have no project column of their own
	row := "$1::jsonb"
	if scoped {
		row = "($1::jsonb || jsonb_build_object('project_id', $2::text))"
	}
	return fmt.Sprintf(`INSERT INTO %s SELECT (jsonb_populate_record(NULL::%s, %s)).* ON CONFLICT DO NOTHING`, table, table, row), scoped, true
}

// walletRowToAdd reports whether a ledger row of the bundle is to be loaded:
// a wallet that already has entries in the target is left alone, because a
// ledger is only ever loaded whole, so importing twice cannot add credit
// twice. had remembers the answer per customer.
func walletRowToAdd(ctx context.Context, tx pgx.Tx, raw json.RawMessage, project string, had map[string]bool) (bool, error) {
	var r struct {
		CustomerID string `json:"customer_id"`
	}
	if err := json.Unmarshal(raw, &r); err != nil {
		return false, err
	}
	seen, known := had[r.CustomerID]
	if !known {
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM wallet_ledger WHERE project_id = $1 AND customer_id = $2)`,
			project, r.CustomerID).Scan(&seen); err != nil {
			return false, err
		}
		had[r.CustomerID] = seen
	}
	return !seen, nil
}

// importCounter keeps the higher of the two counters, so numbering never goes
// backwards. It reports whether the series was new to the target.
func importCounter(ctx context.Context, tx pgx.Tx, raw json.RawMessage, project string) (bool, error) {
	var c struct {
		Series    string `json:"series"`
		NextValue int64  `json:"next_value"`
	}
	if err := json.Unmarshal(raw, &c); err != nil {
		return false, err
	}
	var inserted bool
	err := tx.QueryRow(ctx, `
		INSERT INTO invoice_counters (project_id, series, next_value) VALUES ($1,$2,$3)
		ON CONFLICT (project_id, series) DO UPDATE SET next_value = GREATEST(invoice_counters.next_value, EXCLUDED.next_value)
		RETURNING (xmax = 0)`, project, c.Series, c.NextValue).Scan(&inserted)
	return inserted, err
}

func decodeEvent(raw json.RawMessage, project string, ids *idgen.Seq) (domain.Event, error) {
	var r struct {
		Seq        string          `json:"seq"`
		ID         string          `json:"id"`
		Source     string          `json:"source"`
		Spec       string          `json:"specversion"`
		Type       string          `json:"type"`
		Subject    string          `json:"subject"`
		SubID      *string         `json:"subscription_id"`
		Value      json.Number     `json:"value"`
		EventTime  time.Time       `json:"event_time"`
		ReceivedAt time.Time       `json:"received_at"`
		Properties json.RawMessage `json:"properties"`
	}
	if err := json.Unmarshal(raw, &r); err != nil {
		return domain.Event{}, fmt.Errorf("import events: %w", err)
	}
	v, err := decimal.NewFromString(r.Value.String())
	if err != nil {
		return domain.Event{}, fmt.Errorf("import events: event %q has a bad value", r.ID)
	}
	// seq is this instance's internal ordering key, not part of the event's
	// identity (project, source, id): a fresh one avoids a clash with the same
	// event already imported into another project here.
	ev := domain.Event{
		Seq: ids.Next(), ID: r.ID, Source: r.Source, SpecVersion: r.Spec, Type: r.Type, Subject: r.Subject,
		Time: r.EventTime, ReceivedAt: r.ReceivedAt, ProjectID: project,
		Data: domain.EventData{Value: v, Properties: nonNull(r.Properties)},
	}
	if r.SubID != nil {
		ev.Data.SubscriptionID = *r.SubID
	}
	ev.PayloadHash = events.PayloadHashOf(ev)
	return ev, nil
}

func nonNull(b json.RawMessage) json.RawMessage {
	if string(b) == "null" {
		return nil
	}
	return b
}

// verify runs after the data is loaded, before commit.
func verify(ctx context.Context, tx pgx.Tx, project string, b *Bundle, rep Report, walletHad map[string]bool) ([]Check, error) {
	var checks []Check

	// 1. Every record of the bundle is now in the target, new or already there.
	complete, detail := true, ""
	for kind, n := range b.Footer.Counts {
		if got := rep.Kinds[kind].Added + rep.Kinds[kind].Existed; got != n {
			complete, detail = false, fmt.Sprintf("%s: bundle has %d, target accounts for %d", kind, n, got)
		}
	}
	checks = append(checks, Check{Name: "every record is accounted for", OK: complete, Detail: detail})

	// 1b. Nothing the bundle holds already belongs to ANOTHER project of this
	// instance. Subscription, invoice, budget and credit note ids are unique across
	// an instance, so such a record was not imported: counting it as "already
	// there" would hide that.
	clash, err := crossProjectClashes(ctx, tx, project, b)
	if err != nil {
		return nil, err
	}
	checks = append(checks, Check{Name: "no record belongs to another project", OK: len(clash) == 0, Detail: strings.Join(clash, "; ")})

	// 2. Subscriptions point at plan versions that exist (they pin versions).
	var missing int
	if err := tx.QueryRow(ctx, `
		SELECT count(*) FROM subscriptions s
		 WHERE s.project_id = $1
		   AND NOT EXISTS (SELECT 1 FROM price_plans p WHERE p.id = s.plan_id AND p.version = s.plan_version)`, project).Scan(&missing); err != nil {
		return nil, err
	}
	checks = append(checks, Check{Name: "every subscription's plan version exists", OK: missing == 0,
		Detail: ifNonZero(missing, "%d subscriptions pin a plan version that is not present")})

	// 3. Invoice numbering continues after the highest imported number.
	var behind int
	if err := tx.QueryRow(ctx, `
		SELECT count(*) FROM (SELECT max(substring(number from '[0-9]+$')::bigint) AS top FROM invoices
		                       WHERE project_id = $1 AND number IS NOT NULL) i
		 WHERE i.top >= COALESCE((SELECT next_value FROM invoice_counters WHERE project_id = $1 AND series = 'invoice'), 1)`, project).Scan(&behind); err != nil {
		return nil, err
	}
	checks = append(checks, Check{Name: "invoice numbers continue without a repeat", OK: behind == 0,
		Detail: ifNonZero(behind, "the counter is behind the highest imported number")})

	// 4. A wallet this import loaded has the balance of the bundle's ledger.
	// Wallets that already had entries were left alone and are not compared.
	want := map[string]decimal.Decimal{}
	for _, r := range b.Records {
		if r.Kind != KindWallet {
			continue
		}
		var w struct {
			CustomerID string          `json:"customer_id"`
			Amount     decimal.Decimal `json:"amount"`
		}
		if err := json.Unmarshal(r.Data, &w); err != nil {
			return nil, err
		}
		want[w.CustomerID] = want[w.CustomerID].Add(w.Amount)
	}
	bad := 0
	for cust, sum := range want {
		if walletHad[cust] {
			continue
		}
		var got decimal.Decimal
		if err := tx.QueryRow(ctx, `SELECT COALESCE(sum(amount),0) FROM wallet_ledger WHERE project_id=$1 AND customer_id=$2`, project, cust).Scan(&got); err != nil {
			return nil, err
		}
		if !got.Equal(sum) {
			bad++
		}
	}
	checks = append(checks, Check{Name: "wallet balances match the ledger", OK: bad == 0,
		Detail: ifNonZero(bad, "%d wallets differ from the bundle's ledger")})

	return checks, nil
}

func ifNonZero(n int, format string) string {
	if n == 0 {
		return ""
	}
	return fmt.Sprintf(format, n)
}

// clashTables are the tables with a project column and a single-column key that is unique across the
// whole instance (generated ids). Metric keys, plan ids and customer ids are unique per project, so
// they cannot clash. column names that key's JSON field.
var clashTables = []struct{ kind, table, column string }{
	{KindSubscription, "subscriptions", "id"},
	{KindInvoice, "invoices", "id"},
	{KindBudget, "budgets", "id"},
	{KindCreditNote, "credit_notes", "id"},
}

// crossProjectClashes lists the kinds that have records in the bundle whose key
// already exists under a different project.
func crossProjectClashes(ctx context.Context, tx pgx.Tx, project string, b *Bundle) ([]string, error) {
	var out []string
	for _, t := range clashTables {
		var keys []string
		for _, r := range b.Records {
			if r.Kind != t.kind {
				continue
			}
			var m map[string]json.RawMessage
			if err := json.Unmarshal(r.Data, &m); err != nil {
				return nil, err
			}
			var k string
			if err := json.Unmarshal(m[t.column], &k); err == nil && k != "" {
				keys = append(keys, k)
			}
		}
		if len(keys) == 0 {
			continue
		}
		var n int
		q := fmt.Sprintf(`SELECT count(*) FROM %s WHERE %s = ANY($1) AND project_id <> $2`, t.table, t.column)
		if err := tx.QueryRow(ctx, q, keys, project).Scan(&n); err != nil {
			return nil, err
		}
		if n > 0 {
			out = append(out, fmt.Sprintf("%d %s already exist in another project of this instance", n, t.table))
		}
	}
	return out, nil
}
