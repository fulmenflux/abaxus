# Abaxus API

**Self-hosted billing infrastructure for B2B SaaS and AI platforms.** Tracks metered consumption, applies configurable pricing models, and generates invoices — deployed inside your own environment so usage data never crosses a vendor boundary. Supports both resource-counter billing (API calls, compute time, seats) and outcome-based billing for agentic AI workloads (resolved tickets, completed workflows, agent actions).

---

## What Problem This Solves

Usage-based billing works cleanly at low volume. It breaks in predictable ways as scale increases — and the breaks are not pricing model problems, they are infrastructure problems:

- Events double-counted on network retries (no idempotency enforcement)
- Usage aggregates that lag real consumption (delayed or batched events)
- Invoices that support cannot explain (no traceable audit trail)
- Pricing model changes that break historical data (no meter versioning)
- Multi-region event aggregation left to the team to reconcile manually
- Agent actions and outcome events with no billing model — SaaS billing platforms have no concept of a structured completion payload
- AI infrastructure costs at 35–40% of revenue with no recovery mechanism through metered billing

All current SaaS billing platforms (Stripe Billing, Metronome, Orb, Chargebee) share the same structural constraint: usage data must cross a network boundary to reach their API. This also means they are limited to counter-type metrics — they cannot receive or interpret outcome events from agentic frameworks. Abaxus runs inside your infrastructure, co-located with your events and your agent runtimes.

---

## Authentication

All `/v1/*` routes require `Authorization: Bearer <key>`. Two key types:

- **Publishable key** (`pk_...`) — ingest-only (events endpoint only)
- **Secret key** (`sk_...`) — full access to all management endpoints

---

## 1. Metrics — Define What to Measure

A **metric** is the definition of a billable signal. It controls how raw events are aggregated into a usage total.

**Create:**
```http
POST /v1/metrics
{
  "key": "api_calls",
  "display_name": "API Calls",
  "aggregation_type": "sum",
  "value_type": "integer"
}
```

**Aggregation types:**

| Type | Behaviour |
|------|-----------|
| `sum` | Sum all event values in period |
| `count` | Count of events regardless of value |
| `max` | Highest value seen in period |
| `min` | Lowest value seen in period |
| `last` | Most recent value (gauge-style) |
| `unique_count` | Count of distinct values (e.g. unique users) |
| `percentile` | Configurable percentile of values |

The `key` is the stable identifier used throughout — in plan charges, event ingestion, and usage queries. Metric definitions are versioned; deactivating a metric does not remove historical data.

| Endpoint | Description |
|---|---|
| `POST /v1/metrics` | Create a metric |
| `GET /v1/metrics` | List all metrics (`?active=true` to filter) |
| `PATCH /v1/metrics/:key` | Update display name or properties |
| `DELETE /v1/metrics/:key` | Soft-deactivate |

---

## 2. Price Plans — Define How to Charge

A **price plan** contains one or more **charges**, each tied to a metric and a pricing model. Plans are immutable once created — making a change creates a new version so historical subscriptions are never broken.

**Create:**
```http
POST /v1/price-plans
{
  "id": "plan_growth",
  "name": "Growth",
  "currency": "USD",
  "charges": [
    {
      "key": "api_charge",
      "metric_key": "api_calls",
      "model": "tiered",
      "properties": {
        "tiers": [
          { "up_to": 10000, "unit_amount": "0.001", "flat_amount": "0" },
          { "up_to": null,  "unit_amount": "0.0005", "flat_amount": "0" }
        ]
      }
    },
    {
      "key": "monthly_seat",
      "metric_key": "seats",
      "model": "flat_fee",
      "properties": { "amount": "49.00" }
    }
  ]
}
```

**Pricing models:**

| Model | Properties | Behaviour |
|-------|------------|-----------|
| `per_unit` | `{ unit_amount }` | `quantity × unit_amount` |
| `tiered` | `{ tiers: [{up_to, unit_amount, flat_amount}] }` | Each tier billed independently; most granular cost control |
| `volume` | same tiers shape | All units billed at the tier the total quantity falls into |
| `package` | `{ package_size, unit_amount }` | Rounds up to whole packages |
| `flat_fee` | `{ amount }` | Fixed amount regardless of usage |

> **Meter versioning:** When a pricing model changes, submit the updated plan under the same `id`. Existing subscriptions retain their locked `plan_version`; new subscriptions pick up the latest. Historical invoices remain fully explainable.

| Endpoint | Description |
|---|---|
| `POST /v1/price-plans` | Create a plan (or new version of existing) |
| `GET /v1/price-plans` | List all plans |
| `GET /v1/price-plans/:id/versions` | List all versions of a plan |

---

## 3. Customers — Who Gets Billed

A customer record holds identity and optionally a saved payment method. Payment provider credentials (API keys, webhook secrets) are configured once at the organisation level in **Settings → Integrations → Payment Processing** and shared across all customers — there are no per-customer credentials to manage.

**Create:**
```http
POST /v1/customers
{
  "id": "cust_acme",
  "name": "Acme Corp",
  "billing_provider": "stripe",
  "metadata": { "plan_tier": "growth" },
  "payment_method": {
    "provider": "stripe",
    "provider_customer_id": "cus_xxx",
    "provider_payment_method": "pm_xxx",
    "type": "card",
    "display_brand": "visa",
    "display_last4": "4242",
    "is_default": true
  }
}
```

`billing_provider` is an optional label (`stripe`, `adyen`, `paddle`, `paypal`, `wise`) stored for display and filtering. Credentials are always read from org-level settings at charge time — rotating keys takes effect immediately for all customers.

> **Stripe:** Always supply `provider_customer_id` (`cus_xxx`) alongside `provider_payment_method`. Stripe requires the PaymentMethod to be attached to a Customer for reuse across multiple charges. Without it, the second charge will fail with HTTP 400.

> **Adyen:** Payment methods are tokenised through the **Adyen Drop-in** UI component (see Adyen Drop-in Flow below). Use `POST /v1/customers/:id/adyen-session` to create a checkout session, mount the Drop-in in the browser, then call `POST /v1/customers/:id/adyen-session/complete` after the Drop-in completes. The backend fetches the stored `recurringDetailReference` from Adyen and upserts it as the customer's payment method automatically.

**Patch fields** (`PATCH /v1/customers/:id`):

| Field | Type | Description |
|---|---|---|
| `name` | string | Display name |
| `billing_provider` | string | Provider label — does not affect credentials |
| `status` | string | `active` → `inactive` \| `suspended`; `suspended` → `active`; `inactive` is terminal |
| `metadata` | object | Arbitrary key-value pairs |

| Endpoint | Description |
|---|---|
| `POST /v1/customers` | Create a customer |
| `GET /v1/customers` | List all customers |
| `GET /v1/customers/:id` | Get customer detail |
| `PATCH /v1/customers/:id` | Update name, status, metadata, or billing provider label |
| `DELETE /v1/customers/:id` | Delete a customer |
| `POST /v1/customers/:id/payment-methods` | Replace the default payment method (Stripe) |
| `POST /v1/customers/:id/adyen-session` | Create an Adyen Drop-in checkout session |
| `POST /v1/customers/:id/adyen-session/complete` | Fetch stored Adyen PM and upsert it |
| `PUT /v1/customers/:id/logo` | Upload a logo image |
| `DELETE /v1/customers/:id/logo` | Remove the logo |

---

## 4. Subscriptions — Bind Customer to Plan

A subscription activates a price plan for a customer from a given start date.

**Create:**
```http
POST /v1/subscriptions
{
  "customer_id": "cust_acme",
  "plan_id": "plan_growth",
  "start_date": "2026-01-01T00:00:00Z"
}
```

The subscription captures `plan_version` at creation time, locking the customer to that exact plan definition. Status starts as `active`. To migrate a customer to a new plan version, create a new subscription starting from the desired cutover date.

| Endpoint | Description |
|---|---|
| `POST /v1/subscriptions` | Create a subscription |
| `GET /v1/subscriptions` | List subscriptions (`?customer_id=` to filter) |

---

## 5. Event Ingestion — Record Usage

Events are the raw signal. Each event records a quantity of a metric at a point in time for a customer.

### Single event
```http
POST /v1/events
Authorization: Bearer pk_...

{
  "customer_id": "cust_acme",
  "subscription_id": "sub_xxx",
  "metric_key": "api_calls",
  "value": "1",
  "timestamp": "2026-03-17T14:00:00Z",
  "idempotency_key": "evt_acme_req_abc123"
}
```

Response `202 Accepted` — event is queued and asynchronously aggregated into `usage_aggregates`.

### Batch ingestion
```http
POST /v1/events/batch
{
  "events": [ ...up to 500 EventInput objects... ]
}
```

Returns `207 Multi-Status` — each item has its own `status`, `event_id`, or `error`. Items with a duplicate `idempotency_key` return `idempotent: true` without double-counting.

### Backfill
```http
POST /v1/events/backfill
```

Same shape as batch. Writes directly to the `events` table (bypasses the queue) and invalidates cached `usage_aggregates` for affected customer × metric × month. Use for historical data loads or upstream data corrections.

> **`idempotency_key` is mandatory** on all event paths. The system stores a hash and silently skips duplicates — safe to retry on any network failure.

### Outcome / Completion Events (Agentic AI Workloads)

Outcome-based billing — charging per agent action, resolved ticket, or completed workflow — uses the same event ingestion pipeline with a metric defined around the completion signal rather than a resource counter.

```http
POST /v1/events
{
  "customer_id": "cust_acme",
  "subscription_id": "sub_xxx",
  "metric_key": "resolved_tickets",
  "value": "1",
  "timestamp": "2026-05-30T14:00:00Z",
  "idempotency_key": "outcome_acme_ticket_t-98765",
  "properties": {
    "outcome_type": "resolved_ticket",
    "agent_run_id": "run_abc",
    "model": "claude-sonnet-4-6"
  }
}
```

The metric definition controls aggregation (`sum` for counting completions, `unique_count` for distinct runs). Event source adapters for agentic frameworks (LangChain, AutoGen, CrewAI, OpenAI-compatible APIs, vLLM, Ollama) can emit completion events directly to this endpoint or via the Kafka subscriber. Because the billing engine is co-located with your inference infrastructure, token and completion data never leaves your environment.

### Kafka ingest subscriber (optional)

As an alternative (or complement) to the REST endpoints, abaxus-api can subscribe directly to an external Kafka topic and ingest events from it. This is useful when your system already emits usage events onto a bus and you want to avoid adding an HTTP fan-out step.

**Enable by setting:**

| Variable | Required | Description |
|---|---|---|
| `KAFKA_INGEST_TOPIC` | Yes (to enable) | Topic name to consume from, e.g. `usage.events` |
| `KAFKA_BROKERS` | Yes | Comma-separated broker list, e.g. `kafka:9092` |
| `KAFKA_INGEST_CONSUMER_GROUP` | No | Consumer group name (default: `abaxus-ingest`) |

When `KAFKA_INGEST_TOPIC` is not set, the subscriber is disabled and no Kafka connection is opened.

**Message format** — each Kafka message value must be a JSON object with the same fields as `POST /v1/events`:

```json
{
  "customer_id": "cust_acme",
  "subscription_id": "sub_xxx",
  "metric_key": "api_calls",
  "value": "1",
  "timestamp": "2026-03-17T14:00:00Z",
  "idempotency_key": "evt_acme_req_abc123"
}
```

**Processing guarantees:**

- Messages pass through the same `EventService.Ingest()` pipeline as the REST endpoint — validation, deduplication, and queue enqueue are identical.
- A message that fails validation or whose `idempotency_key` is a duplicate is routed to `<topic>-dlq` (the dead-letter topic) and the offset is committed — it is not redelivered.
- The Kafka ingest consumer group (`abaxus-ingest`) is separate from the internal processing consumer group (`abaxus-worker`) so both workers can run independently against the same or different topics.
- The REST endpoints remain active alongside the subscriber. Deduplication via `idempotency_key` makes it safe to publish to both paths simultaneously.

| Endpoint | Description |
|---|---|
| `POST /v1/events` | Ingest a single event |
| `POST /v1/events/batch` | Ingest up to 500 events in one call |
| `POST /v1/events/backfill` | Backfill historical events (bypasses queue) |
| `GET /v1/events` | List events with filters (`customer_id`, `metric_key`, `timestamp_from`, `timestamp_to`, cursor-paginated) |
| `GET /v1/events/histogram` | Bucketed event counts (`?from=&to=&granularity=day\|week\|month`) |

---

## 6. Checking Current Period Consumption

Two endpoints serve usage data with different consistency guarantees.

### Eventual — fast, from materialised aggregates
```http
GET /v1/usage/summary
  ?customer_id=cust_acme
  &metric_key=api_calls
  &period_start=2026-03-01T00:00:00Z
  &period_end=2026-04-01T00:00:00Z
```

Reads from `usage_aggregates` updated by the background queue worker. Response includes `meta.consistency: "eventual"` and `meta.lag_seconds`. Use for dashboards and real-time displays.

### Exact — authoritative, scans raw events
```http
POST /v1/usage/compute
{
  "customer_id": "cust_acme",
  "subscription_id": "sub_xxx",
  "metric_key": "api_calls",
  "period_start": "2026-03-01T00:00:00Z",
  "period_end":   "2026-04-01T00:00:00Z",
  "idempotency_key": "usage_acme_api_calls_2026-03"
}
```

Real-time aggregation query over raw `events`. Returns `meta.consistency: "exact"` and `late_event_count` (events timestamped in-period but arriving after `period_end`). This is the value used internally when calculating a bill — the authoritative number.

---

## 7. Billing Calculation — Price the Usage

Run a calculation before invoicing to see the full line-item breakdown.

```http
POST /v1/pricing/calculate
{
  "customer_id": "cust_acme",
  "subscription_id": "sub_xxx",
  "period_start": "2026-03-01T00:00:00Z",
  "period_end":   "2026-04-01T00:00:00Z",
  "idempotency_key": "calc_acme_sub_xxx_2026-03"
}
```

Response:
```json
{
  "calculation_id": "calc_01J...",
  "total_amount": "127.50",
  "currency": "USD",
  "line_items": [
    {
      "charge_key": "api_charge",
      "metric_key": "api_calls",
      "model": "tiered",
      "quantity": "85000",
      "amount": "52.50",
      "tiers": [
        { "up_to": 10000, "quantity": "10000", "unit_amount": "0.001", "amount": "10.00" },
        { "up_to": null,  "quantity": "75000", "unit_amount": "0.0005", "amount": "37.50" }
      ]
    },
    {
      "charge_key": "monthly_seat",
      "metric_key": "seats",
      "model": "flat_fee",
      "quantity": "1",
      "amount": "75.00"
    }
  ]
}
```

The `calculation_id` is stored and referenced inside the invoice. Calculations are idempotent.

Preview pricing for a plan without a subscription (e.g. for a pricing page):
```http
POST /v1/pricing/preview
{
  "plan_id": "plan_growth",
  "usage": [
    { "metric_key": "api_calls", "value": "50000" },
    { "metric_key": "seats",     "value": "1" }
  ]
}
```

---

## 8. Invoicing

### Single invoice (one customer)
```http
POST /v1/invoices
{
  "customer_id": "cust_acme",
  "subscription_ids": ["sub_xxx", "sub_yyy"],
  "cutoff_date": "2026-03-31T23:59:59Z"
}
```

- `cutoff_date` becomes `period_end`. `period_start` is derived automatically: the `period_end` of the customer's last invoice, or the earliest subscription `start_date` if no prior invoice exists.
- Explicit `period_start` + `period_end` can be supplied instead of `cutoff_date`.
- Invoices with a $0 total are rejected.
- Re-running with the same effective period is idempotent (the same invoice is returned).
- On creation the invoice enters `issued` status and an audit event is logged.

### Bulk invoice (all active customers at once)
```http
POST /v1/invoices/bulk
{
  "cutoff_date": "2026-03-31T23:59:59Z"
}
```

Iterates every `active` customer. Skips any customer who already has an outstanding `issued` invoice (to prevent double-billing). `period_start` is derived per-customer.

```json
{
  "created": 12,
  "skipped_zero": 3,
  "skipped_existing": 2,
  "errors": [],
  "invoices": [...]
}
```

### Invoice lifecycle

```
issued  →  charge   →  paid
issued  →  archive  →  archived
paid    →  archive  →  archived
```

| Endpoint | Description |
|---|---|
| `POST /v1/invoices` | Create a single invoice |
| `POST /v1/invoices/bulk` | Bulk-create invoices for all active customers |
| `GET /v1/invoices` | List invoices (excludes archived by default) |
| `GET /v1/invoices?status=archived` | List archived invoices |
| `GET /v1/invoices/:id` | Get a single invoice |
| `GET /v1/invoices/:id/events` | Full audit trail (issued, email_sent, email_viewed, payment_charged, payment_failed, archived) |
| `POST /v1/invoices/:id/send-email` | Dispatch invoice email |
| `POST /v1/invoices/:id/email-viewed` | Mark email as viewed |
| `POST /v1/invoices/:id/charge` | Charge via the customer's saved payment method |
| `POST /v1/invoices/:id/archive` | Move to archived status |

---

## 9. Entitlements — Define What Customers Can Access

Entitlements are distinct from pricing. A price plan defines *how much to charge*; entitlements define *what the customer is permitted to do*. They live on the same price plan version so access rights and billing are always in sync, but they are queried and enforced independently through a dedicated API surface.

---

### Data Model

#### `entitlement_definitions`

Attached to a specific `(plan_id, plan_version)` pair. Immutable like the plan itself — adding entitlements to an existing plan version is not allowed; they must be declared when publishing the new version. This ensures a subscription's locked plan version always reflects a complete, consistent contract.

```sql
CREATE TABLE IF NOT EXISTS entitlement_definitions (
    id           TEXT PRIMARY KEY,
    plan_id      TEXT NOT NULL,
    plan_version TEXT NOT NULL,
    feature_key  TEXT NOT NULL,          -- stable slug, e.g. 'sso', 'max_seats', 'api_rate_limit'
    display_name TEXT NOT NULL DEFAULT '',
    type         TEXT NOT NULL,          -- 'boolean' | 'limit' | 'custom'
    value        JSONB NOT NULL,         -- true | 50 | {"rpm": 1000, "burst": 200}
    metric_key   TEXT,                   -- optional: ties a 'limit' to a tracked metric for auto-usage comparison
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (plan_id, plan_version) REFERENCES price_plans(id, version) ON DELETE CASCADE,
    UNIQUE (plan_id, plan_version, feature_key)
);
CREATE INDEX IF NOT EXISTS idx_entitlements_plan    ON entitlement_definitions (plan_id, plan_version);
CREATE INDEX IF NOT EXISTS idx_entitlements_feature ON entitlement_definitions (feature_key);
```

**`type` field:**

| Type | `value` shape | Use case |
|---|---|---|
| `boolean` | `true` / `false` | Feature flags — SSO, priority support, custom branding |
| `limit` | integer or decimal | Numeric caps — max seats, max projects, max API calls/month |
| `custom` | any JSON object | Structured config — rate limit objects, allowlists, tier labels |

**`metric_key` field (optional, `limit` type only):**
When set, the `/v1/entitlements/check` endpoint automatically pulls `current_usage` from `usage_aggregates` for the active period and compares it against `value`. This makes limit enforcement turnkey for any metric already tracked through the events pipeline. Leave null for limits that the application tracks externally (e.g. seat counts managed by the product itself).

---

### Multi-Subscription Resolution

A customer may have more than one active subscription (e.g. a base plan + an add-on). Their effective entitlements are the **union** across all active subscriptions, resolved by type:

| Entitlement type | Merge rule | Rationale |
|---|---|---|
| `boolean` | `OR` — granted if any subscription grants it | Access should expand, never intersect |
| `limit` | `SUM` — add values across subscriptions | Add-ons are additive; base 100 seats + add-on 50 = 150 total |
| `custom` | Latest `plan_version` wins | Most recent definition is authoritative |

Resolution is computed at query time from `subscriptions` (status = `active`) → `entitlement_definitions`. No denormalised `customer_entitlements` table is maintained — the source of truth is always the live subscription graph.

---

### Managing Entitlements on a Plan

Entitlements are declared as part of plan creation. The `definition` JSONB column on `price_plans` already stores the full plan payload — entitlements are embedded under an `entitlements` key alongside `charges`:

```http
POST /v1/price-plans
{
  "id": "plan_growth",
  "version": "2",
  "name": "Growth",
  "currency": "USD",
  "charges": [ ... ],
  "entitlements": [
    {
      "feature_key": "sso",
      "display_name": "Single Sign-On",
      "type": "boolean",
      "value": true
    },
    {
      "feature_key": "max_seats",
      "display_name": "Maximum Seats",
      "type": "limit",
      "value": 50
    },
    {
      "feature_key": "max_api_calls",
      "display_name": "Monthly API Call Limit",
      "type": "limit",
      "value": 1000000,
      "metric_key": "api_calls"
    },
    {
      "feature_key": "rate_limit",
      "display_name": "API Rate Limit",
      "type": "custom",
      "value": { "rpm": 1000, "burst": 200 }
    }
  ]
}
```

The `POST /v1/price-plans` handler writes charges to the `price_plans` definition column and separately inserts each entitlement row into `entitlement_definitions` in the same transaction. Plan versioning semantics are unchanged.

| Endpoint | Description |
|---|---|
| `GET /v1/price-plans/:id/versions/:version/entitlements` | List all entitlement definitions for a plan version |

---

### Querying Customer Entitlements

#### Resolve all entitlements for a customer

```http
GET /v1/entitlements?customer_id=cust_acme
```

Walks the customer's active subscriptions, merges all entitlement definitions by the rules above, and returns the resolved set.

```json
{
  "customer_id": "cust_acme",
  "resolved_at": "2026-03-27T12:00:00Z",
  "sources": ["sub_xxx", "sub_yyy"],
  "entitlements": [
    {
      "feature_key": "sso",
      "display_name": "Single Sign-On",
      "type": "boolean",
      "granted": true,
      "value": true
    },
    {
      "feature_key": "max_seats",
      "display_name": "Maximum Seats",
      "type": "limit",
      "granted": true,
      "value": 150,
      "current_usage": null,
      "exceeded": false
    },
    {
      "feature_key": "max_api_calls",
      "display_name": "Monthly API Call Limit",
      "type": "limit",
      "granted": true,
      "value": 1000000,
      "current_usage": 423817,
      "remaining": 576183,
      "exceeded": false,
      "metric_key": "api_calls"
    },
    {
      "feature_key": "rate_limit",
      "display_name": "API Rate Limit",
      "type": "custom",
      "granted": true,
      "value": { "rpm": 1000, "burst": 200 }
    }
  ]
}
```

`current_usage` and `remaining` are populated only when `metric_key` is set on the definition — pulled from `usage_aggregates` for the active billing period. The consistency is `eventual` (same guarantee as `GET /v1/usage/summary`). For hard enforcement, use `/check` with `/v1/usage/compute` downstream.

#### Check a single feature (hot path)

```http
GET /v1/entitlements/check?customer_id=cust_acme&feature_key=max_api_calls
```

Designed to be called on every request for enforcement. Returns a minimal payload for fast parsing:

```json
{
  "customer_id": "cust_acme",
  "feature_key": "max_api_calls",
  "granted": true,
  "type": "limit",
  "value": 1000000,
  "current_usage": 423817,
  "remaining": 576183,
  "exceeded": false
}
```

For `boolean` types with `granted: false`:
```json
{
  "customer_id": "cust_acme",
  "feature_key": "sso",
  "granted": false,
  "type": "boolean",
  "value": false
}
```

A customer with no active subscriptions returns `granted: false` for all features. A customer whose `limit` is exceeded returns `granted: true, exceeded: true` — the granted flag reflects whether the entitlement exists at all; exceeded is a separate enforcement signal so callers can distinguish "not on plan" from "on plan but over limit".

| Endpoint | Description |
|---|---|
| `GET /v1/entitlements` | Resolve all entitlements for a customer (`?customer_id=`) |
| `GET /v1/entitlements/check` | Check a single feature (`?customer_id=&feature_key=`) |
| `GET /v1/price-plans/:id/versions/:version/entitlements` | List entitlement definitions for a plan version |

---

### Enforcement Architecture

The API answers the question *"is this customer allowed?"* — it does not block requests. Enforcement is the caller's responsibility:

```
Incoming request
    ↓
GET /v1/entitlements/check?customer_id=X&feature_key=sso
    ↓
granted: false  →  return 403 to the user
granted: true   →  proceed
exceeded: true  →  return 429 or enforce overage policy
```

For latency-sensitive paths, cache the resolved entitlement set (e.g. 60 seconds in Redis or an in-process TTL cache) and invalidate on subscription change. The `/check` endpoint itself queries `usage_aggregates` (an indexed read), so it is fast but not zero-cost — caching is recommended above ~100 req/s per customer.

**Overage policy** is not enforced by the API. Three patterns are common:

| Policy | Implementation |
|---|---|
| Hard block | Return 429 when `exceeded: true`; customer must upgrade |
| Soft overage | Allow usage; at invoice time, add an overage line item priced against `total_usage - limit` |
| Grace period | Allow usage for N days after `exceeded: true`; then hard block |

Soft overage requires an additional charge defined in the price plan (e.g. `model: per_unit` charge with `metric_key: api_calls` that only applies above the base limit). The billing calculation engine already handles this naturally through tiered pricing.

---

## 10. Plan & Subscription Version Management

Price plans are immutable by design — every change creates a new version. This section describes the proposed enhancements that make versioning operationally useful: scheduling plan version promotions, deprecating old versions, and amending active subscriptions without breaking historical billing.

### 10.1 Plan Version Metadata (additive, non-breaking)

Three optional columns added to `price_plans`:

```sql
ALTER TABLE price_plans
    ADD COLUMN IF NOT EXISTS effective_from  TIMESTAMPTZ,   -- when this version becomes default for new subs
    ADD COLUMN IF NOT EXISTS changelog       TEXT,          -- human-readable description of changes
    ADD COLUMN IF NOT EXISTS deprecated_at   TIMESTAMPTZ;  -- set to prevent new subscriptions using this version
```

| Field | Purpose |
|-------|---------|
| `effective_from` | Schedule a future version to become the default for new subscriptions automatically. `NULL` means "available but not yet promoted". |
| `changelog` | Free-text description of what changed (e.g. "Raised API limit from 50k to 100k"). Shown in the UI version history view. |
| `deprecated_at` | Prevents new subscriptions from referencing this version. Existing subscriptions are honored until amended. |

**Deprecate a plan version:**

```http
POST /v1/price-plans/:id/deprecate
{ "version": "3" }
```

Response: `200 OK` with updated plan object.

Rules:
- Cannot deprecate a version that has active subscriptions unless `force: true` is passed.
- `force: true` does not affect existing subscriptions — it only sets the `deprecated_at` timestamp to allow the API call to succeed.

---

### 10.2 Subscription Amendments

An **amendment** is a scheduled or immediate change to an active subscription. Rather than mutating the subscription row directly, amendments are stored as a separate audit trail and applied transactionally at the correct moment.

#### Data model

```sql
CREATE TABLE IF NOT EXISTS subscription_amendments (
    id              TEXT PRIMARY KEY,
    subscription_id TEXT NOT NULL REFERENCES subscriptions(id),
    type            TEXT NOT NULL,              -- see amendment types below
    status          TEXT NOT NULL DEFAULT 'scheduled',  -- scheduled | applied | cancelled
    effective_at    TIMESTAMPTZ NOT NULL,        -- when the amendment takes effect
    apply_at_period_end BOOLEAN NOT NULL DEFAULT false,
    payload         JSONB NOT NULL DEFAULT '{}', -- type-specific fields
    applied_at      TIMESTAMPTZ,
    cancelled_at    TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_amendments_subscription ON subscription_amendments (subscription_id, status);
CREATE INDEX IF NOT EXISTS idx_amendments_effective    ON subscription_amendments (effective_at)     WHERE status = 'scheduled';
```

#### Amendment types

| Type | Effect | Payload fields |
|------|--------|----------------|
| `plan_change` | Switch to a new plan version | `new_plan_id`, `new_plan_version` |
| `override_update` | Modify per-subscription charge overrides | `overrides` (JSONB) |
| `pause` | Set subscription status to `paused`; stop billing | — |
| `resume` | Restore status to `active` after a pause | — |
| `cancel` | Set status to `cancelled`; close current billing period | — |

#### Status state machine

```
scheduled ──► applied
     │
     └──────► cancelled
```

- `scheduled` → `applied`: background worker applies the amendment at `effective_at`.
- `scheduled` → `cancelled`: operator cancels before `effective_at` via `DELETE /v1/subscriptions/:id/amendments/:amendment_id`.

#### Timing modes

| Mode | How to specify | When it takes effect |
|------|---------------|---------------------|
| **Immediate** | `apply_at_period_end: false` (default) | At `effective_at` (default: now) |
| **End-of-period** | `apply_at_period_end: true` | At the next billing anchor date |

#### Proration logic for `plan_change`

When a plan change takes effect mid-period:

1. Close the current billing period at `effective_at` using the **old** plan. Create a partial-period invoice for the elapsed time.
2. Open a new billing period starting at `effective_at` using the **new** plan.
3. If `apply_at_period_end: true`, no proration is needed — the old period closes cleanly at its natural end, and the new plan starts immediately after.

The proration calculation uses the existing `POST /v1/pricing/calculate` engine, with `period_start`/`period_end` set to the partial window.

---

### 10.3 API

**Schedule an amendment:**
```http
POST /v1/subscriptions/:id/amendments
{
  "type": "plan_change",
  "effective_at": "2025-04-01T00:00:00Z",
  "apply_at_period_end": false,
  "new_plan_id": "pro",
  "new_plan_version": "4"
}
```

Response: `201 Created`
```json
{
  "id": "amd_01J...",
  "subscription_id": "sub_01J...",
  "type": "plan_change",
  "status": "scheduled",
  "effective_at": "2025-04-01T00:00:00Z",
  "apply_at_period_end": false,
  "payload": { "new_plan_id": "pro", "new_plan_version": "4" },
  "created_at": "2025-03-15T10:00:00Z"
}
```

**List amendments for a subscription:**
```http
GET /v1/subscriptions/:id/amendments
```

Returns all amendments in descending `created_at` order with full status history.

**Cancel a scheduled amendment:**
```http
DELETE /v1/subscriptions/:id/amendments/:amendment_id
```

Returns `204 No Content`. Returns `409 Conflict` if the amendment has already been applied.

**Deprecate a plan version:**
```http
POST /v1/price-plans/:id/deprecate
{ "version": "3" }
```

---

### 10.4 Background Worker

A background goroutine runs alongside the existing invoice worker and processes pending amendments:

```
every 60 seconds:
    SELECT * FROM subscription_amendments
     WHERE status = 'scheduled'
       AND effective_at <= NOW()
     ORDER BY effective_at ASC
     LIMIT 50
     FOR UPDATE SKIP LOCKED

for each amendment:
    BEGIN
        apply amendment logic (update subscriptions row)
        if plan_change and !apply_at_period_end:
            compute proration invoice for old plan
        SET status = 'applied', applied_at = NOW()
    COMMIT
```

SKIP LOCKED ensures multiple API instances never double-apply the same amendment. The 60-second polling interval means amendments are applied within one minute of their `effective_at` — acceptable for subscription lifecycle events.

---

### 10.5 Upgrade Path for Existing Subscriptions

For tenants already using the system, introducing amendments is fully additive:

1. Run the `subscription_amendments` migration (non-destructive DDL).
2. Existing `subscriptions` rows are unaffected — no backfill needed.
3. New `price_plans` rows continue to work as before; `effective_from`, `changelog`, `deprecated_at` are all nullable.
4. Operators begin scheduling amendments only when needed; the worker goroutine starts processing the queue immediately.

---

## End-to-End Flow

```
Define metrics
    ↓
Create price plan  (charges + entitlement definitions; immutable versions)
    ↓
Create customer    (name + optional billing_provider label + optional payment method)
    ↓
Create subscription  (binds customer to plan version; entitlements become active immediately)
    ↓
Check entitlements  (GET /v1/entitlements/check → granted / exceeded)
    ↓
Ingest events      (single / batch / backfill — all idempotent)
    ↓
Check consumption  (summary = eventual,  compute = exact)
    ↓
Calculate billing  (POST /v1/pricing/calculate → line items + total)
    ↓
Create invoice     (single or bulk; cutoff_date derives period_start per customer)
    ↓
Charge invoice  →  paid
   or
Archive invoice →  archived
```

---

## Payment Processing

Charge credentials are read from the global **Integrations → Payment Processing** settings, not from per-customer records. Rotating keys in settings takes effect immediately for all customers.

### Supported providers

| Provider | Charge mechanism | Payment method token |
|---|---|---|
| `stripe` | Stripe PaymentIntents API | `pm_xxx` (Stripe PaymentMethod ID) |
| `adyen` | Adyen Checkout `/payments` with stored method | `recurringDetailReference` |

### Stripe

Payment method records must include `provider_customer_id` (`cus_xxx`) alongside `provider_payment_method`. Stripe requires the PaymentMethod to be attached to a Customer for reuse across multiple charges. Without it, Stripe will reject the second charge with HTTP 400.

Card tokenisation uses Stripe.js / Stripe Elements in the browser — raw card numbers never reach the API.

### Adyen Drop-in Flow

Adyen uses a server-assisted session flow so that the browser Drop-in can store cards without raw card data touching the API:

```
1. POST /v1/customers/:id/adyen-session
   ← { session_id, session_data, client_key, environment }

2. Browser mounts Adyen Web Drop-in with the session.
   User enters card details and submits the Drop-in.
   Adyen stores the card and fires onPaymentCompleted({ resultCode: "Authorised" }).

3. POST /v1/customers/:id/adyen-session/complete
   ← { id, provider: "adyen", display_brand, display_last4, … }
   (API calls Adyen listRecurringDetails, picks the most recent stored method,
    encrypts the recurringDetailReference, and upserts it as the payment method.)
```

`POST /v1/customers/:id/adyen-session` accepts optional query parameters:

| Parameter | Default | Description |
|---|---|---|
| `return_url` | `https://localhost` | Redirect URL for redirect-based payment methods |
| `currency` | `USD` | ISO 4217 currency code for the zero-auth session |

The customer does not need to exist in the database when creating the session — useful for the "new customer" form which pre-generates a customer ID. The `/complete` endpoint does require the customer to exist (so call it after `POST /v1/customers`).

> **Live environment:** `listRecurringDetails` uses `pal-live.adyen.com`. Configure `live_url_prefix` in Settings → Payments for the checkout API calls to route to the correct live region.
