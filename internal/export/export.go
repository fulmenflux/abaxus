// Package export defines pluggable destinations ("sinks") for usage/ledger
// export data — the concrete surface of ADR-007's Usage Ledger Interface.
//
// OSS ships two Sink implementations: PostgresSink (bulk-load via the COPY
// protocol into an operator-supplied destination table) and the webhook path
// (delivered through the webhooks domain's signed, retried pipeline — see
// usage.Handler.Export). S3/Parquet and other warehouse sinks are commercial,
// operator-supplied implementations of this same interface; no cloud SDK
// dependency ships in OSS (ADR-007's open-core boundary).
package export

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
)

// Row is one exported usage-aggregate record, sink-agnostic.
type Row struct {
	CustomerID  string
	MetricKey   string
	PeriodStart time.Time
	PeriodEnd   time.Time
	Value       decimal.Decimal
	EventCount  int64
}

// Sink delivers a batch of usage-aggregate rows to an external destination
// and reports how many rows were accepted.
type Sink interface {
	Name() string
	Send(ctx context.Context, rows []Row) (int, error)
}

// PostgresSink bulk-loads rows into an operator-configured destination table
// via COPY FROM STDIN — a reverse-ETL sink for self-hosters who want to
// mirror usage_aggregates into their own warehouse or replica without a new
// cloud SDK dependency. The destination table must pre-exist with columns
// (customer_id, metric_key, period_start, period_end, agg_value, event_count).
type PostgresSink struct {
	DSN   string
	Table string
}

func (s PostgresSink) Name() string { return "postgres" }

// Send opens a short-lived connection to s.DSN for the duration of the copy.
// Trust boundary: the DSN is supplied by an authenticated secret-key caller,
// the same trust model already applied to webhook subscription URLs — no
// additional destination allowlisting is layered on here.
func (s PostgresSink) Send(ctx context.Context, rows []Row) (int, error) {
	pool, err := pgxpool.New(ctx, s.DSN)
	if err != nil {
		return 0, err
	}
	defer pool.Close()

	data := make([][]any, len(rows))
	for i, r := range rows {
		data[i] = []any{r.CustomerID, r.MetricKey, r.PeriodStart, r.PeriodEnd, r.Value, r.EventCount}
	}
	n, err := pool.CopyFrom(ctx,
		pgx.Identifier{s.Table},
		[]string{"customer_id", "metric_key", "period_start", "period_end", "agg_value", "event_count"},
		pgx.CopyFromRows(data),
	)
	return int(n), err
}
