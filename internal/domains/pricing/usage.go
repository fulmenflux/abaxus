package pricing

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/aggregation"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/projectctx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
)

// UsageError reports that the usage of a metric could not be read, so the
// charges that price it cannot be computed. Its message names the metric but
// not the database error, which Unwrap returns.
type UsageError struct {
	Metric string
	Err    error
}

func (e *UsageError) Error() string { return "failed to read usage of " + e.Metric }
func (e *UsageError) Unwrap() error { return e.Err }

// metricUsage is the usage of one metric over a subscription's period.
type metricUsage struct {
	aggType string // the metric's aggregation type; sum when the metric is unknown
	value   decimal.Decimal
	err     error // the aggregate query failed; value is then zero
}

// planUsage returns the usage of every metric priced by a usage charge (any
// model but flat_fee), keyed by metric key, in two round trips whatever the
// number of charges: one query for the aggregation types of all the metrics,
// then the aggregate of each metric, sent together as one pgx batch. Each
// aggregate is the statement aggregation.Aggregate runs, so the values are
// the ones the charge-by-charge loop produced. A metric priced by several
// charges is aggregated once.
//
// A failure to read the aggregation types falls back to sum, as the loop did.
// A failed aggregate is reported in its metricUsage; both callers refuse to
// price it.
func planUsage(ctx context.Context, db *pgxpool.Pool, charges []domain.Charge,
	customerID, subscriptionID string, start, end time.Time) map[string]metricUsage {
	project := projectctx.From(ctx)
	var keys []string
	out := make(map[string]metricUsage, len(charges))
	for _, c := range charges {
		if c.Model == "flat_fee" {
			continue
		}
		if _, seen := out[c.MetricKey]; !seen {
			out[c.MetricKey] = metricUsage{aggType: string(aggregation.Sum)}
			keys = append(keys, c.MetricKey)
		}
	}
	if len(keys) == 0 {
		return out
	}

	if rows, err := db.Query(ctx,
		`SELECT key, aggregation_type FROM metrics WHERE key = ANY($1) AND ($2 = '' OR project_id = $2)`,
		keys, project); err == nil {
		typed := make(map[string]bool, len(keys))
		for rows.Next() {
			var key, t string
			if rows.Scan(&key, &t) != nil || typed[key] || t == "" {
				continue
			}
			typed[key] = true
			u := out[key]
			u.aggType = t
			out[key] = u
		}
		rows.Close()
	}

	batch := &pgx.Batch{}
	for _, key := range keys {
		q, args := aggregation.AggregateQuery(aggregation.Type(out[key].aggType), aggregation.AggregateParams{
			ProjectID: project, CustomerID: customerID, SubscriptionID: subscriptionID,
			MetricKey: key, PeriodStart: start, PeriodEnd: end,
		})
		batch.Queue(q, args...)
	}
	br := db.SendBatch(ctx, batch)
	for _, key := range keys {
		u := out[key]
		var count int64
		if u.err = br.QueryRow().Scan(&u.value, &count); u.err != nil {
			u.value = decimal.Zero
		}
		out[key] = u
	}
	// Close reports the first error of the batch, which a Scan above already
	// recorded against its metric; values read before it stay valid.
	_ = br.Close()
	return out
}
