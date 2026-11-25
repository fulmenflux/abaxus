// Package domain holds all shared data types used across the application.
// It has zero internal dependencies — it is the import-graph anchor.
package domain

import (
	"encoding/json"
	"time"

	"github.com/shopspring/decimal"
)

// ── API errors ───────────────────────────────────────────────────────────────

type APIError struct {
	Code             string `json:"code"`
	Message          string `json:"message"`
	Field            string `json:"field,omitempty"`
	RequestID        string `json:"request_id,omitempty"`
	DocumentationURL string `json:"documentation_url,omitempty"`
}

// Error implements the error interface so *APIError can be returned as error.
func (e *APIError) Error() string { return e.Message }

type APIErrorResponse struct {
	Error APIError `json:"error"`
}

// ── Pagination ───────────────────────────────────────────────────────────────

type CursorPage[T any] struct {
	Data       []T    `json:"data"`
	HasMore    bool   `json:"has_more"`
	NextCursor string `json:"next_cursor,omitempty"`
}

// ── Projects ──────────────────────────────────────────────────────────────────

// Project is a logical namespace that isolates all billing resources
// (customers, metrics, subscriptions, events, invoices, price plans).
// Every API key is bound to exactly one project; the master key bypasses
// project filtering and has visibility across all projects.
type Project struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	Status      string    `json:"status"` // active | archived
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type ProjectInput struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

type ProjectPatch struct {
	Name        *string `json:"name,omitempty"`
	Description *string `json:"description,omitempty"`
	Status      *string `json:"status,omitempty"`
}

// ── API keys ─────────────────────────────────────────────────────────────────

type APIKey struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Prefix    string    `json:"prefix"`
	KeyHash   string    `json:"-"`
	KeyType   string    `json:"key_type"` // "publishable" | "secret"
	ProjectID string    `json:"project_id"`
	CreatedAt time.Time `json:"created_at"`
	Active    bool      `json:"active"`
}

type APIKeyCreateInput struct {
	Name    string `json:"name"`
	KeyType string `json:"key_type"`
}

type APIKeyCreateResponse struct {
	APIKey
	RawKey string `json:"raw_key"`
}

// ── Events (CloudEvents v1.0 envelope — ADR-005) ─────────────────────────────

// DefaultEventSource is the CloudEvents source applied when a producer sends
// none. It is a constant, never derived from the endpoint.
const DefaultEventSource = "default"

// Event is the canonical internal event representation: a CloudEvents v1.0
// envelope. Core attributes (id, source, specversion, type, subject, time)
// are top-level; everything billing-specific lives in Data.
//
// Seq is a server-generated ULID used purely for internal ordering and
// cursor pagination. CloudEvents' id is producer-assigned and not guaranteed
// to sort chronologically, so it cannot serve that role. Seq and ProjectID
// are not CloudEvents core attributes, but they DO need real json tags (not
// "-"): Event round-trips through JSON as the internal queue payload between
// the ingest handler and the pgq worker (see events/service_impl.go and
// pgq/worker.go), and "-" fields silently zero out across that hop.
type Event struct {
	Seq         string    `json:"seq"`
	ID          string    `json:"id"`
	Source      string    `json:"source"`
	SpecVersion string    `json:"specversion"`
	Type        string    `json:"type"`
	Subject     string    `json:"subject"`
	Time        time.Time `json:"time"`
	ReceivedAt  time.Time `json:"received_at"`
	ProjectID   string    `json:"project_id"`
	Data        EventData `json:"data"`

	// PayloadHash fingerprints the billing-relevant content of the event
	// (type, subject, subscription, value and properties; not the time, which
	// producers re-stamp on retry). The idempotency layer stores it with the key so a
	// reused id carrying different content is reported as a conflict rather
	// than silently dropped. Needs a real json tag: it travels with the event
	// through the internal queue.
	PayloadHash string `json:"payload_hash,omitempty"`

	// AggregationPeriodOverride is set by the ingest path when the
	// route_to_next_period late-event policy (ADR-002) reassigns which
	// billing period this event aggregates into, without rewriting Time
	// (the CloudEvents attribute — and the audit record of when the event
	// actually happened — must stay untouched). Needs a real json tag for
	// the same reason as Seq/ProjectID: it must survive the internal queue
	// payload round-trip.
	AggregationPeriodOverride *time.Time `json:"aggregation_period_override,omitempty"`
}

// EventData is the CloudEvents "data" payload — everything billing-specific
// that has no dedicated CloudEvents core attribute.
type EventData struct {
	SubscriptionID string          `json:"subscription_id,omitempty"`
	Value          decimal.Decimal `json:"value"`
	Properties     json.RawMessage `json:"properties,omitempty"`
}

// EventInput is the CloudEvents envelope accepted by the ingestion endpoints.
//
// Source is the CloudEvents `source` attribute and, together with ID, the
// idempotency identity of the event within a project. It is optional: when a
// producer omits it the server uses DefaultEventSource, so the same id sent
// through any endpoint (single, batch, backfill, Kafka) is the same event.
// The ingest channel is deliberately NOT part of the identity.
type EventInput struct {
	ID          string    `json:"id"`
	Source      string    `json:"source,omitempty"`
	SpecVersion string    `json:"specversion,omitempty"`
	Type        string    `json:"type"`
	Subject     string    `json:"subject"`
	Time        string    `json:"time,omitempty"`
	Data        EventData `json:"data"`
}

type BatchEventInput struct {
	Events []EventInput `json:"events"`
}

type BatchItemResult struct {
	Index       int    `json:"index"`
	Status      int    `json:"status"`
	EventID     string `json:"event_id,omitempty"`
	Idempotent  bool   `json:"idempotent,omitempty"`
	Quarantined bool   `json:"quarantined,omitempty"`
	// Conflict is set when the id was already used with different content.
	// The original event is kept; the new payload is recorded as an anomaly.
	Conflict bool      `json:"conflict,omitempty"`
	Error    *APIError `json:"error,omitempty"`
}

type BatchResponse struct {
	Results []BatchItemResult `json:"results"`
}

// ── Metrics (billable metric definitions) ────────────────────────────────────

type Metric struct {
	Key             string   `json:"key"`
	DisplayName     string   `json:"display_name"`
	AggregationType string   `json:"aggregation_type"`
	ValueType       string   `json:"value_type"`
	FilterableProps []string `json:"filterable_properties,omitempty"`
	Active          bool     `json:"active"`
	CreatedAt       string   `json:"created_at,omitempty"`

	// ClockSkewToleranceSeconds is the max amount (seconds) an event's `time`
	// may be ahead of server "now" before ingest rejects it (ADR-002).
	// Zero on read from an unset row is normalised to the config default.
	ClockSkewToleranceSeconds int `json:"clock_skew_tolerance_seconds,omitempty"`
	// LateEventPolicy governs events whose `time` falls in a month earlier
	// than the current one: accept_into_open_period | route_to_next_period |
	// reject | quarantine (ADR-002). Empty on read is normalised to the
	// config default.
	LateEventPolicy string `json:"late_event_policy,omitempty"`

	// Kind distinguishes plain usage counters from agentic outcome events
	// (ADR-006): "counter" (default) | "outcome". Events ingested against an
	// "outcome" metric must carry a validated OutcomePayload in properties
	// instead of free-form JSON. Immutable after creation, like AggregationType.
	Kind string `json:"kind,omitempty"`
}

// OutcomePayload is the validated properties shape required for events
// ingested against a Metric with Kind == "outcome" (ADR-006): agentic
// billing needs a discrete outcome_type plus optional run/model context,
// rather than arbitrary free-form properties.
type OutcomePayload struct {
	OutcomeType string `json:"outcome_type"`
	AgentRunID  string `json:"agent_run_id,omitempty"`
	Model       string `json:"model,omitempty"`
}

// ── Usage ────────────────────────────────────────────────────────────────────

type UsageSummary struct {
	CustomerID  string          `json:"customer_id"`
	MetricKey   string          `json:"metric_key"`
	PeriodStart time.Time       `json:"period_start"`
	PeriodEnd   time.Time       `json:"period_end"`
	Value       decimal.Decimal `json:"value"`
	GroupBy     map[string]any  `json:"group_by,omitempty"`
	Meta        UsageMeta       `json:"meta"`
}

type UsageMeta struct {
	Consistency string `json:"consistency"`
	LagSeconds  int64  `json:"lag_seconds,omitempty"`
}

type UsageComputeRequest struct {
	CustomerID     string `json:"customer_id"`
	SubscriptionID string `json:"subscription_id,omitempty"`
	MetricKey      string `json:"metric_key"`
	PeriodStart    string `json:"period_start"`
	PeriodEnd      string `json:"period_end"`
	IdempotencyKey string `json:"idempotency_key"`
}

type UsageComputeResult struct {
	CustomerID     string          `json:"customer_id"`
	SubscriptionID string          `json:"subscription_id,omitempty"`
	MetricKey      string          `json:"metric_key"`
	PeriodStart    time.Time       `json:"period_start"`
	PeriodEnd      time.Time       `json:"period_end"`
	Value          decimal.Decimal `json:"value"`
	EventCount     int64           `json:"event_count"`
	LateEventCount int64           `json:"late_event_count"`
	Checksum       string          `json:"checksum"`
	ComputedAt     time.Time       `json:"computed_at"`
	Meta           UsageMeta       `json:"meta"`
}

// ── Usage verify / drift (ADR-009) ───────────────────────────────────────────
//
// POST /v1/usage/verify recomputes the exact aggregate for every materialised
// usage_aggregates row in the requested window and diffs it against the
// stored agg_value/event_count. This is the OSS, point-in-time,
// single-instance self-check; continuous/cross-platform, dollar-quantified
// reconciliation with an approved correction workflow is the commercial
// product (see README ADR-009) — this endpoint intentionally does not grow
// into that.

type UsageVerifyRequest struct {
	CustomerID  string `json:"customer_id,omitempty"`
	MetricKey   string `json:"metric_key,omitempty"`
	PeriodStart string `json:"period_start"`
	PeriodEnd   string `json:"period_end"`
}

type UsageDriftItem struct {
	CustomerID        string          `json:"customer_id"`
	MetricKey         string          `json:"metric_key"`
	PeriodStart       time.Time       `json:"period_start"`
	PeriodEnd         time.Time       `json:"period_end"`
	MaterializedValue decimal.Decimal `json:"materialized_value"`
	RecomputedValue   decimal.Decimal `json:"recomputed_value"`
	Drift             decimal.Decimal `json:"drift"`
	MaterializedCount int64           `json:"materialized_event_count"`
	RecomputedCount   int64           `json:"recomputed_event_count"`
}

type UsageVerifyResult struct {
	PeriodStart  time.Time        `json:"period_start"`
	PeriodEnd    time.Time        `json:"period_end"`
	CheckedCount int              `json:"checked_count"`
	DriftedCount int              `json:"drifted_count"`
	TotalDrift   decimal.Decimal  `json:"total_drift"`
	Drifted      []UsageDriftItem `json:"drifted"`
	ComputedAt   time.Time        `json:"computed_at"`
	Meta         UsageVerifyMeta  `json:"meta"`
}

type UsageVerifyMeta struct {
	// Scope is always "point_in_time_single_instance" — see the package
	// comment above. It's returned explicitly so API consumers can't
	// mistake this for the continuous, cross-platform commercial check.
	Scope string `json:"scope"`
}

// ── Usage/ledger export sinks (ADR-007's concrete surface, Phase 5) ─────────
//
// POST /v1/usage/export computes materialised usage_aggregates rows for a
// window and hands them to a pluggable export.Sink. OSS ships two sinks:
// "postgres" (bulk-load into an operator-supplied destination table via the
// COPY protocol — a reverse-ETL sink for self-hosters) and "webhook" (deliver
// via the webhooks domain's signed, retried pipeline). S3/Parquet and other
// warehouse sinks are commercial, operator-supplied implementations of the
// same export.Sink interface — no cloud SDK dependency ships in OSS.

type ExportDestination struct {
	// DSN and Table are required when Sink == "postgres".
	DSN   string `json:"dsn,omitempty"`
	Table string `json:"table,omitempty"`
}

type UsageExportRequest struct {
	CustomerID  string            `json:"customer_id,omitempty"`
	MetricKey   string            `json:"metric_key,omitempty"`
	PeriodStart string            `json:"period_start"`
	PeriodEnd   string            `json:"period_end"`
	Sink        string            `json:"sink"` // "postgres" | "webhook"
	Destination ExportDestination `json:"destination,omitempty"`
}

type UsageExportResult struct {
	Sink     string `json:"sink"`
	RowCount int    `json:"row_count"`
	Status   string `json:"status"`
}

// ── Webhooks (interop surface, Phase 5) ──────────────────────────────────────

// WebhookSubscription is a registered outbound delivery target. EventTypes
// entries are matched against the event_type published via webhooks.Writer;
// "*" subscribes to everything.
type WebhookSubscription struct {
	ID         string    `json:"id"`
	URL        string    `json:"url"`
	EventTypes []string  `json:"event_types"`
	Active     bool      `json:"active"`
	CreatedAt  time.Time `json:"created_at,omitempty"`
}

type WebhookSubscriptionInput struct {
	URL        string   `json:"url"`
	EventTypes []string `json:"event_types"`
}

// WebhookSubscriptionCreateResponse includes Secret exactly once, at creation
// time — it is never retrievable again (only its encrypted form is stored),
// matching the api_keys raw-key-shown-once pattern.
type WebhookSubscriptionCreateResponse struct {
	WebhookSubscription
	Secret string `json:"secret"`
}

// WebhookDelivery is one delivery attempt cycle for one subscription+event,
// exposed read-only for delivery observability/debugging.
type WebhookDelivery struct {
	ID             int64      `json:"id"`
	SubscriptionID string     `json:"subscription_id"`
	EventType      string     `json:"event_type"`
	Status         string     `json:"status"`
	AttemptCount   int        `json:"attempt_count"`
	MaxAttempts    int        `json:"max_attempts"`
	LastError      string     `json:"last_error,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	DeliveredAt    *time.Time `json:"delivered_at,omitempty"`
}

// ── Entitlements ──────────────────────────────────────────────────────────────

// EntitlementInput is accepted inside a price plan body at creation time.
type EntitlementInput struct {
	FeatureKey  string `json:"feature_key"`
	DisplayName string `json:"display_name"`
	// Type is "boolean", "limit", or "custom".
	Type  string          `json:"type"`
	Value json.RawMessage `json:"value"`
	// MetricKey links a "limit" entitlement to a tracked metric so that
	// current_usage is automatically populated from usage_aggregates.
	MetricKey string `json:"metric_key,omitempty"`
}

// EntitlementDefinition is the persisted form, enriched with DB-generated fields.
type EntitlementDefinition struct {
	ID          string          `json:"id"`
	PlanID      string          `json:"plan_id"`
	PlanVersion string          `json:"plan_version"`
	FeatureKey  string          `json:"feature_key"`
	DisplayName string          `json:"display_name"`
	Type        string          `json:"type"`
	Value       json.RawMessage `json:"value"`
	MetricKey   string          `json:"metric_key,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
}

// ResolvedEntitlement is one entry in the merged entitlement set returned
// for a specific customer. Limit types include usage fields when metric_key
// is set; boolean and custom types omit them.
type ResolvedEntitlement struct {
	FeatureKey   string          `json:"feature_key"`
	DisplayName  string          `json:"display_name"`
	Type         string          `json:"type"`
	Granted      bool            `json:"granted"`
	Value        json.RawMessage `json:"value"`
	MetricKey    string          `json:"metric_key,omitempty"`
	CurrentUsage *float64        `json:"current_usage,omitempty"`
	Remaining    *float64        `json:"remaining,omitempty"`
	Exceeded     bool            `json:"exceeded"`
}

// EntitlementsResponse is the full resolved payload for GET /v1/entitlements.
type EntitlementsResponse struct {
	CustomerID   string                `json:"customer_id"`
	ResolvedAt   time.Time             `json:"resolved_at"`
	Sources      []string              `json:"sources"`
	Entitlements []ResolvedEntitlement `json:"entitlements"`
}

// EntitlementCheckResponse is the minimal payload for GET /v1/entitlements/check.
type EntitlementCheckResponse struct {
	CustomerID   string          `json:"customer_id"`
	FeatureKey   string          `json:"feature_key"`
	Granted      bool            `json:"granted"`
	Type         string          `json:"type,omitempty"`
	Value        json.RawMessage `json:"value,omitempty"`
	MetricKey    string          `json:"metric_key,omitempty"`
	CurrentUsage *float64        `json:"current_usage,omitempty"`
	Remaining    *float64        `json:"remaining,omitempty"`
	Exceeded     bool            `json:"exceeded"`
}

// ── Price plans ───────────────────────────────────────────────────────────────

type PricePlan struct {
	ID            string             `json:"id"`
	Name          string             `json:"name"`
	Version       string             `json:"version"`
	Currency      string             `json:"currency"`
	Charges       []Charge           `json:"charges"`
	Entitlements  []EntitlementInput `json:"entitlements,omitempty"`
	EffectiveFrom *time.Time         `json:"effective_from,omitempty"`
	Changelog     string             `json:"changelog,omitempty"`
	DeprecatedAt  *time.Time         `json:"deprecated_at,omitempty"`
	RawDef        json.RawMessage    `json:"-"`
	CreatedAt     time.Time          `json:"created_at"`
}

type DeprecatePlanInput struct {
	Version string `json:"version"`
	Force   bool   `json:"force,omitempty"`
}

type Charge struct {
	Key        string          `json:"key"`
	MetricKey  string          `json:"metric_key"`
	Model      string          `json:"model"` // per_unit, tiered, volume, package, flat_fee
	Properties json.RawMessage `json:"properties"`
	// TaxRate is the VAT percent for this charge on e-invoices. Empty uses the
	// seller's default rate.
	TaxRate string `json:"tax_rate,omitempty"`
}

type PerUnitProps struct {
	UnitAmount decimal.Decimal `json:"unit_amount"`
}

type Tier struct {
	UpTo       *int64          `json:"up_to"` // nil = infinity
	UnitAmount decimal.Decimal `json:"unit_amount"`
	FlatAmount decimal.Decimal `json:"flat_amount"`
}

type TieredProps struct {
	Tiers []Tier `json:"tiers"`
}

type VolumeProps struct {
	Tiers []Tier `json:"tiers"`
}

type PackageProps struct {
	PackageSize int64           `json:"package_size"`
	UnitAmount  decimal.Decimal `json:"unit_amount"`
}

type FlatFeeProps struct {
	Amount decimal.Decimal `json:"amount"`
}

// ── Subscription amendments ───────────────────────────────────────────────────

type SubscriptionAmendment struct {
	ID               string          `json:"id"`
	SubscriptionID   string          `json:"subscription_id"`
	Type             string          `json:"type"`   // plan_change | override_update | pause | resume | cancel
	Status           string          `json:"status"` // scheduled | applied | cancelled
	EffectiveAt      time.Time       `json:"effective_at"`
	ApplyAtPeriodEnd bool            `json:"apply_at_period_end"`
	Payload          json.RawMessage `json:"payload"`
	AppliedAt        *time.Time      `json:"applied_at,omitempty"`
	CancelledAt      *time.Time      `json:"cancelled_at,omitempty"`
	CreatedAt        time.Time       `json:"created_at"`
}

type AmendmentInput struct {
	Type             string `json:"type"`
	EffectiveAt      string `json:"effective_at,omitempty"`
	ApplyAtPeriodEnd bool   `json:"apply_at_period_end"`
	// plan_change fields
	NewPlanID      string `json:"new_plan_id,omitempty"`
	NewPlanVersion string `json:"new_plan_version,omitempty"`
	// override_update fields
	Overrides json.RawMessage `json:"overrides,omitempty"`
}

// ── Subscriptions ─────────────────────────────────────────────────────────────

type Subscription struct {
	ID            string          `json:"id"`
	CustomerID    string          `json:"customer_id"`
	PlanID        string          `json:"plan_id"`
	PlanVersion   string          `json:"plan_version"`
	StartDate     time.Time       `json:"start_date"`
	EndDate       *time.Time      `json:"end_date,omitempty"`
	Overrides     json.RawMessage `json:"overrides,omitempty"`
	BillingAnchor int             `json:"billing_anchor,omitempty"`
	Status        string          `json:"status"`
	CreatedAt     time.Time       `json:"created_at"`
}

type SubscriptionPatch struct {
	CustomerID  *string `json:"customer_id,omitempty"`
	PlanID      *string `json:"plan_id,omitempty"`
	PlanVersion *string `json:"plan_version,omitempty"`
	StartDate   *string `json:"start_date,omitempty"`
	Status      *string `json:"status,omitempty"`
}

type SubscriptionInput struct {
	CustomerID    string          `json:"customer_id"`
	PlanID        string          `json:"plan_id"`
	PlanVersion   string          `json:"plan_version,omitempty"`
	StartDate     string          `json:"start_date"`
	EndDate       string          `json:"end_date,omitempty"`
	Overrides     json.RawMessage `json:"overrides,omitempty"`
	BillingAnchor int             `json:"billing_anchor,omitempty"`
}

// ── Pricing calculation ────────────────────────────────────────────────────────

type CalculateRequest struct {
	CustomerID     string `json:"customer_id"`
	SubscriptionID string `json:"subscription_id"`
	PeriodStart    string `json:"period_start"`
	PeriodEnd      string `json:"period_end"`
	IdempotencyKey string `json:"idempotency_key"`
}

type CalculationResult struct {
	CalculationID  string          `json:"calculation_id"`
	CustomerID     string          `json:"customer_id"`
	SubscriptionID string          `json:"subscription_id"`
	PeriodStart    time.Time       `json:"period_start"`
	PeriodEnd      time.Time       `json:"period_end"`
	Currency       string          `json:"currency"`
	TotalAmount    decimal.Decimal `json:"total_amount"`
	LineItems      []LineItem      `json:"line_items"`
	Checksum       string          `json:"checksum"`
	ComputedAt     time.Time       `json:"computed_at"`
}

type LineItem struct {
	// TaxRate is the VAT percent copied from the charge. Empty means the seller's default.
	TaxRate    string          `json:"tax_rate,omitempty"`
	ChargeKey  string          `json:"charge_key"`
	MetricKey  string          `json:"metric_key"`
	Model      string          `json:"model"`
	Quantity   decimal.Decimal `json:"quantity"`
	UnitAmount decimal.Decimal `json:"unit_amount,omitempty"`
	Amount     decimal.Decimal `json:"amount"`
	Tiers      []TierBreakdown `json:"tiers,omitempty"`
}

type TierBreakdown struct {
	UpTo       *int64          `json:"up_to"`
	Quantity   decimal.Decimal `json:"quantity"`
	UnitAmount decimal.Decimal `json:"unit_amount"`
	Amount     decimal.Decimal `json:"amount"`
}

type PreviewRequest struct {
	PlanID      string `json:"plan_id"`
	PlanVersion string `json:"plan_version,omitempty"`
	Usage       []struct {
		MetricKey string          `json:"metric_key"`
		Value     decimal.Decimal `json:"value"`
	} `json:"usage"`
}

// ── Event histogram ───────────────────────────────────────────────────────────

type HistogramBucket struct {
	Date       string          `json:"date"`
	Count      int64           `json:"count"`
	TotalValue decimal.Decimal `json:"total_value"`
}

type HistogramResponse struct {
	Buckets []HistogramBucket `json:"buckets"`
}

// ── Invoices ──────────────────────────────────────────────────────────────────

type InvoiceSubscriptionBilling struct {
	SubscriptionID string          `json:"subscription_id"`
	CalculationID  string          `json:"calculation_id"`
	Amount         decimal.Decimal `json:"amount"`
	LineItems      []LineItem      `json:"line_items"`
}

type Invoice struct {
	ID string `json:"id"`
	// Number is the legal invoice number, assigned once when the invoice is
	// issued, from one gapless series per project. Never reused.
	Number string `json:"number,omitempty"`
	// CreditApplied is prepaid credit used toward the invoice when it was charged.
	CreditApplied decimal.Decimal              `json:"credit_applied"`
	CustomerID    string                       `json:"customer_id"`
	PeriodStart   time.Time                    `json:"period_start"`
	PeriodEnd     time.Time                    `json:"period_end"`
	Currency      string                       `json:"currency"`
	TotalAmount   decimal.Decimal              `json:"total_amount"`
	Status        string                       `json:"status"` // issued, void
	Source        string                       `json:"source"` // manual, auto
	Billings      []InvoiceSubscriptionBilling `json:"billings"`
	CreatedAt     time.Time                    `json:"created_at"`
}

type InvoiceInput struct {
	CustomerID      string   `json:"customer_id"`
	SubscriptionIDs []string `json:"subscription_ids"`
	// Explicit period — use when you know the exact dates.
	PeriodStart string `json:"period_start,omitempty"`
	PeriodEnd   string `json:"period_end,omitempty"`
	// CutoffDate — alternative to explicit period dates. Becomes period_end;
	// period_start is derived from the customer's last invoice or earliest subscription start.
	CutoffDate     string `json:"cutoff_date,omitempty"`
	IdempotencyKey string `json:"idempotency_key,omitempty"`
}

type InvoiceEvent struct {
	ID        string          `json:"id"`
	InvoiceID string          `json:"invoice_id"`
	Type      string          `json:"type"`  // issued, email_sent, email_viewed, payment_charged, payment_failed
	Actor     string          `json:"actor"` // system, user, worker
	Metadata  json.RawMessage `json:"metadata,omitempty"`
	CreatedAt time.Time       `json:"created_at"`
}

// ── Customers ─────────────────────────────────────────────────────────────────

type Customer struct {
	ID                string            `json:"id"`
	Name              string            `json:"name"`
	LogoURL           *string           `json:"logo_url"`
	BillingProvider   string            `json:"billing_provider"`
	Status            string            `json:"status"`
	SubscriptionCount int64             `json:"subscription_count"`
	TotalRevenueCents int64             `json:"total_revenue_cents"`
	Currency          string            `json:"currency"`
	Metadata          map[string]string `json:"metadata"`
	CreatedAt         time.Time         `json:"created_at"`
	UpdatedAt         time.Time         `json:"updated_at"`
}

type CustomerDetail struct {
	Customer
	PaymentMethod *PaymentMethod `json:"payment_method,omitempty"`
}

type CustomerInput struct {
	ID              string              `json:"id,omitempty"`
	Name            string              `json:"name"`
	BillingProvider string              `json:"billing_provider,omitempty"`
	Metadata        map[string]string   `json:"metadata,omitempty"`
	PaymentMethod   *PaymentMethodInput `json:"payment_method,omitempty"`
}

type CustomerPatch struct {
	Name            *string           `json:"name,omitempty"`
	BillingProvider *string           `json:"billing_provider,omitempty"`
	Status          *string           `json:"status,omitempty"`
	Metadata        map[string]string `json:"metadata,omitempty"`
}

// ── Payment provider credential types (used for org-level settings) ───────────

type StripeCredentials struct {
	Env            string `json:"env"`
	PublishableKey string `json:"publishable_key"`
	SecretKey      string `json:"secret_key"`
	WebhookSecret  string `json:"webhook_secret,omitempty"`
}

type PaddleCredentials struct {
	Env      string `json:"env"`
	VendorID string `json:"vendor_id"`
	APIKey   string `json:"api_key"`
}

type PayPalCredentials struct {
	Env          string `json:"env"`
	ClientID     string `json:"client_id"`
	ClientSecret string `json:"client_secret"`
	WebhookID    string `json:"webhook_id,omitempty"`
}

type WiseCredentials struct {
	Env       string `json:"env"`
	APIToken  string `json:"api_token"`
	ProfileID string `json:"profile_id"`
}

type AdyenCredentials struct {
	APIKey          string `json:"api_key"`
	MerchantAccount string `json:"merchant_account"`
	ClientKey       string `json:"client_key"`                // browser-side key for Drop-in
	Environment     string `json:"environment"`               // "test" | "live"
	LiveURLPrefix   string `json:"live_url_prefix,omitempty"` // required for live
}

type WorldpayCredentials struct {
	APIKey      string `json:"api_key"`
	MerchantID  string `json:"merchant_id"` // Payrix/Worldpay for Platforms entity (merchant) id
	Environment string `json:"environment"` // "test" | "live"
}

type CustomerListResponse struct {
	Customers  []Customer       `json:"customers"`
	Pagination CursorPagination `json:"pagination"`
	Meta       CustomerListMeta `json:"meta"`
}

type CursorPagination struct {
	NextCursor *string `json:"next_cursor"`
	HasMore    bool    `json:"has_more"`
	Limit      int     `json:"limit"`
}

type CustomerListMeta struct {
	Total       int64 `json:"total"`
	ActiveCount int64 `json:"active_count"`
}

type CustomerLogoResponse struct {
	LogoURL string `json:"logo_url"`
}

// ── Payment methods ───────────────────────────────────────────────────────────

// PaymentMethod is the API-safe view. Encrypted provider tokens are never
// included in responses — only display-safe fields are exposed.
type PaymentMethod struct {
	ID              string    `json:"id"`
	CustomerID      string    `json:"customer_id"`
	Provider        string    `json:"provider"`
	Type            string    `json:"type"`
	DisplayBrand    string    `json:"display_brand,omitempty"`
	DisplayLast4    string    `json:"display_last4,omitempty"`
	DisplayExpMonth int       `json:"display_exp_month,omitempty"`
	DisplayExpYear  int       `json:"display_exp_year,omitempty"`
	IsDefault       bool      `json:"is_default"`
	CreatedAt       time.Time `json:"created_at"`
}

// PaymentMethodInput is accepted by POST /v1/customers/:id/payment-methods.
// The caller submits the provider-issued token (e.g. Stripe pm_xxx) — never
// raw card numbers. The API encrypts the token before persisting.
type PaymentMethodInput struct {
	Provider              string `json:"provider"`                       // 'stripe'
	ProviderCustomerID    string `json:"provider_customer_id,omitempty"` // Stripe cus_xxx
	ProviderPaymentMethod string `json:"provider_payment_method"`        // Stripe pm_xxx
	Type                  string `json:"type"`                           // 'card'
	DisplayBrand          string `json:"display_brand,omitempty"`
	DisplayLast4          string `json:"display_last4,omitempty"`
	DisplayExpMonth       int    `json:"display_exp_month,omitempty"`
	DisplayExpYear        int    `json:"display_exp_year,omitempty"`
	IsDefault             bool   `json:"is_default"`
}

// ── Bulk invoicing ────────────────────────────────────────────────────────────

type BulkInvoiceInput struct {
	// CutoffDate is the period_end for every customer invoice (RFC3339).
	// Each customer's period_start is derived as the end of their last invoice,
	// or the earliest active subscription start_date if no prior invoice exists.
	CutoffDate string `json:"cutoff_date"`
}

type BulkInvoiceError struct {
	CustomerID string `json:"customer_id"`
	Error      string `json:"error"`
}

type BulkInvoiceResult struct {
	Created         int                `json:"created"`
	SkippedZero     int                `json:"skipped_zero"`
	SkippedExisting int                `json:"skipped_existing"`
	Errors          []BulkInvoiceError `json:"errors"`
	Invoices        []Invoice          `json:"invoices"`
}

// ── Settings ──────────────────────────────────────────────────────────────────

type SettingsRow struct {
	SectionName  string          `json:"section_name"`
	SectionOrder int             `json:"section_order"`
	PageName     string          `json:"page_name"`
	PageOrder    int             `json:"page_order"`
	Settings     json.RawMessage `json:"settings"`
	UpdatedAt    time.Time       `json:"updated_at"`
}

type SettingsUpsertInput struct {
	SectionOrder *int            `json:"section_order,omitempty"`
	PageOrder    *int            `json:"page_order,omitempty"`
	Settings     json.RawMessage `json:"settings"`
}

// ── Audit Logs (ADR-004: append-only, hash-chained) ──────────────────────────

// AuditLog is one entry in the append-only audit ledger. Seq/PrevHash/Hash
// form the hash chain (ADR-004): Hash = ComputeChainHash(PrevHash, entry),
// computed by the audit.Writer at write time and re-derivable by
// GET /v1/audit-logs/verify without trusting the stored value.
type AuditLog struct {
	Seq        int64           `json:"seq"`
	ID         string          `json:"id"`
	EventType  string          `json:"event_type"`
	EntityType string          `json:"entity_type"`
	EntityID   string          `json:"entity_id"`
	Actor      string          `json:"actor"`
	Metadata   json.RawMessage `json:"metadata,omitempty"`
	CreatedAt  time.Time       `json:"created_at"`
	PrevHash   string          `json:"prev_hash"`
	Hash       string          `json:"hash"`
	// ProjectID is the chain the entry belongs to; used by verification, not part of the response.
	ProjectID string `json:"-"`
}

// AuditVerifyResult is the response of GET /v1/audit-logs/verify: recomputes
// the hash chain in seq order and reports the first break, if any. Core is
// tamper-*evidence* only (this check); external anchoring and RBAC-scoped
// compliance exports are commercial (ADR-004).
type AuditVerifyResult struct {
	CheckedCount int64     `json:"checked_count"`
	Valid        bool      `json:"valid"`
	BrokenAtSeq  *int64    `json:"broken_at_seq,omitempty"`
	BrokenAtID   string    `json:"broken_at_id,omitempty"`
	ComputedAt   time.Time `json:"computed_at"`
}

// ── Credit notes ─────────────────────────────────────────────────────────────

// CreditNote corrects an issued invoice. It never edits the invoice: the
// invoice keeps its number and content, and the credit note has its own number
// from its own gapless series. Amounts are net of VAT and positive.
type CreditNote struct {
	ID            string          `json:"id"`
	Number        string          `json:"number"`
	InvoiceID     string          `json:"invoice_id"`
	InvoiceNumber string          `json:"invoice_number"`
	CustomerID    string          `json:"customer_id"`
	Reason        string          `json:"reason"`
	Currency      string          `json:"currency"`
	PeriodStart   time.Time       `json:"period_start"`
	PeriodEnd     time.Time       `json:"period_end"`
	Lines         []LineItem      `json:"lines"`
	NetAmount     decimal.Decimal `json:"net_amount"`
	CreatedAt     time.Time       `json:"created_at"`
}

// CreditNoteInput asks for a credit note. Without Amount the whole invoice is
// credited, line by line. With Amount that much (net) is credited as one line.
type CreditNoteInput struct {
	Reason string `json:"reason"`
	Amount string `json:"amount,omitempty"`
}
