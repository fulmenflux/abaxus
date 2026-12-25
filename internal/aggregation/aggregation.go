// Package aggregation defines the supported metric aggregation methods,
// their SQL expressions, and the full event ingestion/aggregation contract.
package aggregation

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/shopspring/decimal"
)

// Type represents a named aggregation method.
type Type string

// Supported aggregation types.
const (
	Sum         Type = "sum"
	Count       Type = "count"
	Max         Type = "max"
	Min         Type = "min"
	Last        Type = "last"
	UniqueCount Type = "unique_count"
	Percentile  Type = "percentile"
)

// all is the ordered list of every registered aggregation type.
var all = []Type{Sum, Count, Max, Min, Last, UniqueCount, Percentile}

// validSet enables O(1) membership checks.
var validSet = func() map[Type]bool {
	m := make(map[Type]bool, len(all))
	for _, t := range all {
		m[t] = true
	}
	return m
}()

// IsValid reports whether t is a known aggregation type.
func (t Type) IsValid() bool { return validSet[t] }

// All returns a copy of every registered aggregation type.
func All() []Type { return append([]Type(nil), all...) }

// ── Database abstraction ──────────────────────────────────────────────────────

// Executor abstracts the database operations needed by an Aggregator.
// It is satisfied by both *pgxpool.Pool and pgx.Tx, allowing aggregators
// to work inside or outside transactions without change.
type Executor interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// ── Aggregation contract ──────────────────────────────────────────────────────

// AggregateParams holds the parameters for an aggregation query.
type AggregateParams struct {
	// ProjectID scopes the aggregate to one project. A customer id and a metric
	// key are unique only inside a project, so every caller that knows the
	// project must set it; empty means all projects (master key, no project).
	ProjectID      string
	CustomerID     string
	SubscriptionID string // optional — omit to aggregate across all subscriptions
	MetricKey      string
	PeriodStart    time.Time
	PeriodEnd      time.Time
}

// AggregateResult holds the output of an Aggregate call.
type AggregateResult struct {
	Value      decimal.Decimal
	EventCount int64
}

// Aggregator defines the full lifecycle of a metric aggregation:
// how events are written to the events table and how aggregate values are computed.
type Aggregator interface {
	// SQL returns the SQL expression used in SELECT queries for this aggregation type.
	SQL() string
	// IsValid reports whether the receiver is a recognised aggregation type.
	IsValid() bool
	// Ingest writes one event directly into the events table via the given executor.
	// The executor may be a connection pool or an in-progress transaction.
	// Returns (true, nil) when the row was inserted, (false, nil) when the event was
	// a duplicate (idempotency_key conflict, ON CONFLICT DO NOTHING), and (false, err)
	// on any real database error.
	Ingest(ctx context.Context, event domain.Event) (inserted bool, err error)
	// Aggregate computes the aggregated value and event count over the given period.
	Aggregate(ctx context.Context, p AggregateParams) (AggregateResult, error)
}
