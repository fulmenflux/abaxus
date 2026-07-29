// Package ledger defines the Usage Ledger Interface (ADR-007): the single,
// normalized contract — usage aggregates + raw event access + audit ledger +
// export — that a commercial control plane consumes. Abaxus core
// implements it (Core, below) by reusing the exact service functions that
// already back the OSS HTTP endpoints (internal/domains/usage,
// internal/domains/events, internal/domains/auditlogs — Phase 2/3/5 work),
// not a re-implementation. An adapter for another metering engine
// (OpenMeter, Lago, a home-grown pipeline) would implement the same
// interface so the commercial layer runs unmodified against it.
//
// Known limitation, stated rather than papered over: this interface and the
// domain/events/auditlogs types it references currently live under
// internal/, which Go's tooling refuses to let another module import. That
// is fine today — there is no commercial-consumer module yet, and building
// one is explicitly out of scope for this release (see the release
// checklist's Phase 6 note: "design task, not an implementation task").
// Before a real out-of-module adapter can exist, this contract and its
// referenced types need to move to a public module boundary. That is
// deliberately left as follow-up work, not solved here.
package ledger

import (
	"context"
	"time"

	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/auditlogs"
	"github.com/abaxus/abaxus-api/internal/domains/events"
	"github.com/abaxus/abaxus-api/internal/domains/usage"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/abaxus/abaxus-api/internal/webhooks"
	"github.com/jackc/pgx/v5/pgxpool"
)

// UsageLedger is ADR-007's normalized contract.
type UsageLedger interface {
	UsageReader
	EventReader
	AuditReader
	ExportRequester
}

// UsageReader exposes eventual (materialised) usage, exact (recomputed)
// usage, and the point-in-time drift check — the same three read paths OSS
// serves at /v1/usage/{summary,compute,verify}.
type UsageReader interface {
	UsageSummary(ctx context.Context, customerID, metricKey string, periodStart time.Time) (domain.UsageSummary, error)
	UsageCompute(ctx context.Context, customerID, subscriptionID, metricKey string, periodStart, periodEnd time.Time) (domain.UsageComputeResult, error)
	UsageVerify(ctx context.Context, customerID, metricKey string, periodStart, periodEnd time.Time) (domain.UsageVerifyResult, error)
}

// EventReader exposes raw CloudEvents-envelope event access — list and
// histogram, matching /v1/events and /v1/events/histogram.
type EventReader interface {
	ListEvents(ctx context.Context, f events.ListFilter) (domain.CursorPage[domain.Event], error)
	EventHistogram(ctx context.Context, from, to time.Time, granularity, customerID, metricKey, outcomeType string) (domain.HistogramResponse, error)
}

// AuditReader exposes the append-only, hash-chained audit ledger — list,
// verify, and per-entity trail, matching /v1/audit-logs/{list,verify,trail}.
// Tamper-*evidence* only, per ADR-004; external anchoring and RBAC-scoped
// compliance exports are commercial and layer on top of this same read path.
type AuditReader interface {
	ListAuditLogs(ctx context.Context, f auditlogs.AuditLogFilter) ([]domain.AuditLog, error)
	VerifyAuditChain(ctx context.Context) (domain.AuditVerifyResult, error)
	AuditTrail(ctx context.Context, entityType, entityID string) ([]domain.AuditLog, error)
}

// ExportRequester triggers an export of usage-aggregate rows to a pluggable
// sink (export.Sink) — the concrete surface ADR-007 promises, matching
// POST /v1/usage/export.
type ExportRequester interface {
	ExportUsage(ctx context.Context, customerID, metricKey, sink string, periodStart, periodEnd time.Time, dest domain.ExportDestination) (domain.UsageExportResult, error)
}

// Core is the OSS implementation of UsageLedger — a thin adapter over the
// same repositories/services the HTTP handlers use. It exists to prove the
// interface is actually implementable by this codebase without new
// plumbing; nothing in OSS constructs or calls Core today (there is no
// commercial consumer yet), so it is deliberately not wired into
// container.App or internal/server.
type Core struct {
	usageRepo usage.UsageRepository
	db        *pgxpool.Pool
	eventSvc  events.EventService
	auditRepo auditlogs.AuditLogRepository
	webhooks  *webhooks.Writer
}

var _ UsageLedger = (*Core)(nil)

// NewCore builds a Core from the application container.
func NewCore(app *container.App) *Core {
	return &Core{
		usageRepo: usage.NewPostgresRepository(app.DB),
		db:        app.DB,
		eventSvc:  events.NewEventService(events.NewRepository(app.EventStore, app.Queue, app.DB), app.Metrics),
		auditRepo: auditlogs.NewPostgresRepository(app.DB),
		webhooks:  app.Webhooks,
	}
}

func (c *Core) UsageSummary(ctx context.Context, customerID, metricKey string, periodStart time.Time) (domain.UsageSummary, error) {
	value, updatedAt, err := usage.Summary(ctx, c.usageRepo, customerID, metricKey, periodStart)
	if err != nil {
		return domain.UsageSummary{}, err
	}
	lagSeconds := time.Since(updatedAt).Milliseconds() / 1000
	return domain.UsageSummary{
		CustomerID:  customerID,
		MetricKey:   metricKey,
		PeriodStart: periodStart,
		Value:       value,
		Meta:        domain.UsageMeta{Consistency: config.ConsistencyEventual, LagSeconds: lagSeconds},
	}, nil
}

func (c *Core) UsageCompute(ctx context.Context, customerID, subscriptionID, metricKey string, periodStart, periodEnd time.Time) (domain.UsageComputeResult, error) {
	return usage.Compute(ctx, c.usageRepo, c.db, customerID, subscriptionID, metricKey, periodStart, periodEnd)
}

func (c *Core) UsageVerify(ctx context.Context, customerID, metricKey string, periodStart, periodEnd time.Time) (domain.UsageVerifyResult, error) {
	return usage.Verify(ctx, c.usageRepo, c.db, customerID, metricKey, periodStart, periodEnd)
}

func (c *Core) ListEvents(ctx context.Context, f events.ListFilter) (domain.CursorPage[domain.Event], error) {
	return c.eventSvc.List(ctx, f)
}

func (c *Core) EventHistogram(ctx context.Context, from, to time.Time, granularity, customerID, metricKey, outcomeType string) (domain.HistogramResponse, error) {
	return c.eventSvc.Histogram(ctx, from, to, granularity, customerID, metricKey, outcomeType)
}

func (c *Core) ListAuditLogs(ctx context.Context, f auditlogs.AuditLogFilter) ([]domain.AuditLog, error) {
	return c.auditRepo.List(ctx, f)
}

func (c *Core) VerifyAuditChain(ctx context.Context) (domain.AuditVerifyResult, error) {
	return auditlogs.Verify(ctx, c.auditRepo)
}

func (c *Core) AuditTrail(ctx context.Context, entityType, entityID string) ([]domain.AuditLog, error) {
	return c.auditRepo.Trail(ctx, entityType, entityID)
}

func (c *Core) ExportUsage(ctx context.Context, customerID, metricKey, sink string, periodStart, periodEnd time.Time, dest domain.ExportDestination) (domain.UsageExportResult, error) {
	projectID := middleware.ProjectIDFromContext(ctx)
	if projectID == "" {
		projectID = "proj_default"
	}
	return usage.Export(ctx, c.usageRepo, c.webhooks, projectID, customerID, metricKey, sink, periodStart, periodEnd, dest)
}
