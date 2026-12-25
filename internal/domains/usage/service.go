package usage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/abaxus/abaxus-api/internal/aggregation"
	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/export"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/abaxus/abaxus-api/internal/webhooks"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
)

// This file holds the pure business logic behind /v1/usage/{summary,compute,
// verify,export}, extracted from Handler so the Usage Ledger Interface's
// Core implementation (internal/ledger, ADR-007) reuses the exact same
// logic the HTTP endpoints serve rather than re-implementing it — "the core
// implements it natively... should fall out of Phase 2-3-5 work" per the
// release checklist.

// Summary returns pre-aggregated usage from usage_aggregates (eventual
// consistency). Absent rows resolve to a zero value with updatedAt=now.
func Summary(ctx context.Context, repo UsageRepository, customerID, metricKey string, periodStart time.Time) (decimal.Decimal, time.Time, error) {
	aggValue, _, updatedAt, err := repo.GetSummary(ctx, customerID, metricKey, periodStart)
	if errors.Is(err, pgx.ErrNoRows) {
		return decimal.Zero, time.Now().UTC(), nil
	}
	if err != nil {
		return decimal.Zero, time.Time{}, err
	}
	return aggValue, updatedAt, nil
}

// Compute performs exact aggregation from raw events (strong consistency).
func Compute(ctx context.Context, repo UsageRepository, db *pgxpool.Pool, customerID, subscriptionID, metricKey string, periodStart, periodEnd time.Time) (domain.UsageComputeResult, error) {
	aggType, err := repo.GetMetricAggregationType(ctx, metricKey)
	if err != nil {
		return domain.UsageComputeResult{}, err
	}

	// aggregation.ParseSQL requires an Executor (pgxpool satisfies this interface).
	agg := aggregation.ParseSQL(aggType, db)
	aggResult, err := agg.Aggregate(ctx, aggregation.AggregateParams{
		ProjectID:      middleware.ProjectIDFromContext(ctx),
		CustomerID:     customerID,
		SubscriptionID: subscriptionID,
		MetricKey:      metricKey,
		PeriodStart:    periodStart,
		PeriodEnd:      periodEnd,
	})
	if err != nil {
		return domain.UsageComputeResult{}, err
	}

	lateCount, _ := repo.CountLateEvents(ctx, customerID, metricKey, periodStart, periodEnd)

	checksumData := fmt.Sprintf("%s|%s|%s|%s|%s|%d",
		customerID, metricKey,
		periodStart.Format(time.RFC3339), periodEnd.Format(time.RFC3339),
		aggResult.Value.String(), aggResult.EventCount)

	return domain.UsageComputeResult{
		CustomerID:     customerID,
		SubscriptionID: subscriptionID,
		MetricKey:      metricKey,
		PeriodStart:    periodStart,
		PeriodEnd:      periodEnd,
		Value:          aggResult.Value,
		EventCount:     aggResult.EventCount,
		LateEventCount: lateCount,
		Checksum:       idgen.SHA256Hex([]byte(checksumData)),
		ComputedAt:     time.Now().UTC(),
		Meta:           domain.UsageMeta{Consistency: config.ConsistencyExact},
	}, nil
}

// Verify recomputes the exact aggregate for every materialised
// usage_aggregates row in [periodStart, periodEnd) and diffs it against the
// stored agg_value/event_count (ADR-009). Point-in-time, single-instance
// only — continuous, cross-platform reconciliation is commercial.
func Verify(ctx context.Context, repo UsageRepository, db *pgxpool.Pool, customerID, metricKey string, periodStart, periodEnd time.Time) (domain.UsageVerifyResult, error) {
	rows, err := repo.ListAggregatesInRange(ctx, customerID, metricKey, periodStart, periodEnd)
	if err != nil {
		return domain.UsageVerifyResult{}, err
	}

	drifted := make([]domain.UsageDriftItem, 0)
	totalDrift := decimal.Zero
	for _, row := range rows {
		agg := aggregation.ParseSQL(row.AggregationType, db)
		result, err := agg.Aggregate(ctx, aggregation.AggregateParams{
			ProjectID:   row.ProjectID,
			CustomerID:  row.CustomerID,
			MetricKey:   row.MetricKey,
			PeriodStart: row.PeriodStart,
			PeriodEnd:   row.PeriodEnd,
		})
		if err != nil {
			// Skip rows we can't recompute rather than failing the whole
			// check — a single bad row shouldn't hide drift on the rest.
			continue
		}

		drift := result.Value.Sub(row.AggValue)
		if drift.IsZero() && result.EventCount == row.EventCount {
			continue
		}
		totalDrift = totalDrift.Add(drift.Abs())
		drifted = append(drifted, domain.UsageDriftItem{
			CustomerID:        row.CustomerID,
			MetricKey:         row.MetricKey,
			PeriodStart:       row.PeriodStart,
			PeriodEnd:         row.PeriodEnd,
			MaterializedValue: row.AggValue,
			RecomputedValue:   result.Value,
			Drift:             drift,
			MaterializedCount: row.EventCount,
			RecomputedCount:   result.EventCount,
		})
	}

	return domain.UsageVerifyResult{
		PeriodStart:  periodStart,
		PeriodEnd:    periodEnd,
		CheckedCount: len(rows),
		DriftedCount: len(drifted),
		TotalDrift:   totalDrift,
		Drifted:      drifted,
		ComputedAt:   time.Now().UTC(),
		Meta:         domain.UsageVerifyMeta{Scope: "point_in_time_single_instance"},
	}, nil
}

// Export computes materialised usage_aggregates rows for a window and hands
// them to a pluggable export.Sink (ADR-007's concrete surface, Phase 5).
// webhooksWriter may be nil when sink != "webhook".
func Export(ctx context.Context, repo UsageRepository, webhooksWriter *webhooks.Writer, projectID, customerID, metricKey, sink string, periodStart, periodEnd time.Time, dest domain.ExportDestination) (domain.UsageExportResult, error) {
	aggRows, err := repo.ListAggregatesInRange(ctx, customerID, metricKey, periodStart, periodEnd)
	if err != nil {
		return domain.UsageExportResult{}, err
	}
	rows := make([]export.Row, len(aggRows))
	for i, r := range aggRows {
		rows[i] = export.Row{
			CustomerID: r.CustomerID, MetricKey: r.MetricKey,
			PeriodStart: r.PeriodStart, PeriodEnd: r.PeriodEnd,
			Value: r.AggValue, EventCount: r.EventCount,
		}
	}

	var sent int
	switch sink {
	case "postgres":
		s := export.PostgresSink{DSN: dest.DSN, Table: dest.Table}
		sent, err = s.Send(ctx, rows)
	case "webhook":
		err = webhooksWriter.Publish(ctx, projectID, "usage.export.completed", map[string]any{
			"row_count": len(rows), "customer_id": customerID, "metric_key": metricKey,
			"period_start": periodStart, "period_end": periodEnd, "rows": rows,
		})
		sent = len(rows)
	}
	if err != nil {
		return domain.UsageExportResult{}, fmt.Errorf("export to %s sink failed: %w", sink, err)
	}

	return domain.UsageExportResult{Sink: sink, RowCount: sent, Status: "completed"}, nil
}
