package aggregation

import (
	"context"
	"fmt"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
)

// implSQL is the Aggregator implementation backed by a SQL executor.
type implSQL struct {
	t  Type
	db Executor
}

// NewSQL returns an Aggregator for t using db as the database executor.
func NewSQL(t Type, db Executor) Aggregator { return implSQL{t: t, db: db} }

// ParseSQL constructs an Aggregator from a raw string using db as the executor.
// Unknown type strings are treated as invalid (IsValid returns false) but still
// produce a default SUM expression so callers can degrade gracefully.
func ParseSQL(s string, db Executor) Aggregator { return NewSQL(Type(s), db) }

func (i implSQL) SQL() string   { return sqlFor(i.t) }
func (i implSQL) IsValid() bool { return i.t.IsValid() }

// Ingest writes one event directly into the events table. It does not
// de-duplicate: events is append-only (ADR-020) and idempotency_keys decides
// whether an event is new, in eventstore.WriteBatch. Callers of this legacy
// single-event path must claim the key first.
func (i implSQL) Ingest(ctx context.Context, event domain.Event) (bool, error) {
	tag, err := i.db.Exec(ctx,
		`INSERT INTO events
		 (seq, id, source, specversion, type, subject, subscription_id, value, event_time, received_at, properties, project_id)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
		event.Seq, event.ID, event.Source, event.SpecVersion, event.Type, event.Subject,
		event.Data.SubscriptionID, event.Data.Value, event.Time, event.ReceivedAt, event.Data.Properties, event.ProjectID,
	)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// Aggregate computes the aggregated value and event count over the given period.
// When AggregateParams.SubscriptionID is non-empty the query is restricted to
// events belonging to that subscription.
func (i implSQL) Aggregate(ctx context.Context, p AggregateParams) (AggregateResult, error) {
	var res AggregateResult
	query, args := AggregateQuery(i.t, p)
	err := i.db.QueryRow(ctx, query, args...).Scan(&res.Value, &res.EventCount)
	if err != nil {
		res.Value = decimal.Zero
	}
	return res, err
}

// AggregateQuery returns the statement Aggregate runs for t and p, and its
// arguments. It scans to (value, event count). Callers that aggregate several
// metrics send these statements together in one pgx batch.
func AggregateQuery(t Type, p AggregateParams) (string, []any) {
	query := fmt.Sprintf(
		`SELECT COALESCE(%s, 0), COUNT(*) FROM events
		 WHERE subject = $1 AND type = $2
		   AND event_time >= $3 AND event_time < $4`,
		sqlFor(t))
	args := []any{p.CustomerID, p.MetricKey, p.PeriodStart, p.PeriodEnd}
	if p.SubscriptionID != "" {
		args = append(args, p.SubscriptionID)
		query += fmt.Sprintf(` AND subscription_id = $%d`, len(args))
	}
	if p.ProjectID != "" {
		args = append(args, p.ProjectID)
		query += fmt.Sprintf(` AND project_id = $%d`, len(args))
	}
	return query, args
}

// sqlFor returns the SQL expression for t, defaulting to SUM(value) for unknown types.
func sqlFor(t Type) string {
	switch t {
	case Sum:
		return "SUM(value)"
	case Count:
		return "COUNT(value)::DECIMAL(20,10)"
	case Max:
		return "MAX(value)"
	case Min:
		return "MIN(value)"
	case Last:
		// The value of the latest event in the filtered set, computed in the same
		// scan as the count. Equal times are broken by seq (assigned at ingest,
		// increasing), so the later arrival wins.
		return "(array_agg(value ORDER BY event_time DESC, seq DESC))[1]"
	case UniqueCount:
		// Outcome-kind metrics (ADR-006) naturally dedupe by agent_run_id;
		// plain counters dedupe by user_id. COALESCE keeps one aggregation
		// type serving both without a per-metric SQL branch.
		return "COUNT(DISTINCT COALESCE(properties->>'agent_run_id', properties->>'user_id'))::DECIMAL(20,10)"
	default:
		return "SUM(value)"
	}
}
