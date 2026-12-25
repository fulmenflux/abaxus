// Package migrations runs idempotent DDL migrations against the database.
package migrations

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

const migrationSQL = `
-- ── Projects (logical namespace for all billing resources) ───────────────────
-- Every API key, customer, metric, subscription, invoice, price plan, and
-- event row belongs to exactly one project. The master key bypasses project
-- filtering and has superadmin visibility across all projects.
CREATE TABLE IF NOT EXISTS projects (
    id          TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    status      TEXT NOT NULL DEFAULT 'active',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
-- Seed the default project so existing rows (migrated via DEFAULT) remain valid.
INSERT INTO projects (id, name, description, status)
VALUES ('proj_default', 'Default', 'Auto-created default project', 'active')
ON CONFLICT (id) DO NOTHING;

-- ── Events + idempotency: migrated to the CloudEvents v1.0 envelope (ADR-005).
-- Hard cutover (no production data predates this change): the previous
-- ULID-primary-key / global-idempotency_key schema is dropped and recreated
-- rather than ALTERed, since the identity model itself changed (caller-
-- assigned CloudEvents id + source replaces the server-generated id).
--
-- Guarded so this only ever fires once: Run() executes this whole script on
-- every process startup (there is no schema-version table), so an
-- unconditional DROP here would silently wipe events/idempotency_keys on
-- every restart forever, not just during the one-time cutover. The guard
-- detects the pre-CloudEvents schema by the absence of the 'source' column
-- and never matches again once the new schema exists.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = 'events')
       AND NOT EXISTS (
           SELECT 1 FROM information_schema.columns
           WHERE table_name = 'events' AND column_name = 'source'
       )
    THEN
        DROP TABLE events;
        DROP TABLE IF EXISTS idempotency_keys;
    END IF;
END $$;

-- Fast pre-check table consulted by the ingest handler before enqueueing,
-- so a duplicate can be reported synchronously without touching the events
-- table (which is written asynchronously by the pgq worker). Keyed by
-- project so two projects reusing the same source+id never collide
-- (ADR-003): key_hash = HashKey(source + "\x1f" + id).
CREATE TABLE IF NOT EXISTS idempotency_keys (
    project_id  TEXT NOT NULL DEFAULT 'proj_default',
    key_hash    TEXT NOT NULL,
    event_id    TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (project_id, key_hash)
);
CREATE INDEX IF NOT EXISTS idx_idemp_created ON idempotency_keys USING brin (created_at);

-- Core events table — a CloudEvents v1.0 envelope.
-- seq is a server-generated ULID used purely for internal ordering/cursor
-- pagination; it is never part of the CloudEvents wire contract. id+source
-- are the caller-assigned CloudEvents identity, unique per project.
CREATE TABLE IF NOT EXISTS events (
    seq             TEXT PRIMARY KEY,
    id              TEXT NOT NULL,
    source          TEXT NOT NULL,
    specversion     TEXT NOT NULL DEFAULT '1.0',
    type            TEXT NOT NULL,
    subject         TEXT NOT NULL,
    subscription_id TEXT,
    value           DECIMAL(20,10) NOT NULL,
    event_time      TIMESTAMPTZ NOT NULL,
    received_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    properties      JSONB,
    project_id      TEXT NOT NULL DEFAULT 'proj_default',
    UNIQUE (project_id, source, id)
);

-- ADR-008: monthly RANGE partitioning of events on event_time — the concrete
-- mitigation for the Postgres scale ceiling. One-time transition, guarded via
-- pg_partitioned_table so it only runs once (same restart-safety concern as
-- the guarded DROP above). Postgres requires the partition key in every
-- unique constraint, so (project_id, source, id) becomes
-- (project_id, source, id, event_time) here: the real idempotency guarantee
-- is the pre-insert check against idempotency_keys (ADR-003), this
-- ON CONFLICT is defense-in-depth against concurrent double-insert races, and
-- normal retries always resend an identical event_time.
DO $$
DECLARE
    month_cursor DATE;
    max_month    DATE;
    partition_name TEXT;
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = 'events')
       AND NOT EXISTS (
           SELECT 1 FROM pg_partitioned_table pt
           JOIN pg_class c ON c.oid = pt.partrelid
           WHERE c.relname = 'events'
       )
    THEN
        ALTER TABLE events RENAME TO events_unpartitioned;

        CREATE TABLE events (
            seq             TEXT NOT NULL,
            id              TEXT NOT NULL,
            source          TEXT NOT NULL,
            specversion     TEXT NOT NULL DEFAULT '1.0',
            type            TEXT NOT NULL,
            subject         TEXT NOT NULL,
            subscription_id TEXT,
            value           DECIMAL(20,10) NOT NULL,
            event_time      TIMESTAMPTZ NOT NULL,
            received_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            properties      JSONB,
            project_id      TEXT NOT NULL DEFAULT 'proj_default',
            PRIMARY KEY (seq, event_time),
            UNIQUE (project_id, source, id, event_time)
        ) PARTITION BY RANGE (event_time);

        -- Cover every month present in existing data, plus always at least
        -- one month ahead of "now" so ingest never stalls waiting on the
        -- rollover job (internal/pgq or an ops cron) to create the next one.
        SELECT date_trunc('month', COALESCE(MIN(event_time), NOW())),
               date_trunc('month', COALESCE(MAX(event_time), NOW()))
          INTO month_cursor, max_month
          FROM events_unpartitioned;

        IF max_month < date_trunc('month', NOW()) + INTERVAL '1 month' THEN
            max_month := date_trunc('month', NOW()) + INTERVAL '1 month';
        END IF;

        WHILE month_cursor <= max_month LOOP
            partition_name := 'events_' || to_char(month_cursor, 'YYYY_MM');
            EXECUTE format(
                'CREATE TABLE IF NOT EXISTS %I PARTITION OF events FOR VALUES FROM (%L) TO (%L)',
                partition_name, month_cursor, month_cursor + INTERVAL '1 month'
            );
            month_cursor := month_cursor + INTERVAL '1 month';
        END LOOP;

        -- Catch-all for rows outside the created range (very old backfills,
        -- clock-skew edge cases) so ingest never fails outright on a missing
        -- partition.
        CREATE TABLE IF NOT EXISTS events_default PARTITION OF events DEFAULT;

        INSERT INTO events SELECT * FROM events_unpartitioned;
        DROP TABLE events_unpartitioned;
    END IF;
END $$;

-- Billable metric definitions
CREATE TABLE IF NOT EXISTS metrics (
    key               TEXT PRIMARY KEY,
    display_name      TEXT NOT NULL DEFAULT '',
    aggregation_type  TEXT NOT NULL,
    value_type        TEXT NOT NULL DEFAULT 'decimal',
    filterable_props  TEXT[],
    active            BOOLEAN DEFAULT TRUE,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
-- ADR-002: per-metric clock-skew tolerance and late-event policy.
-- Defaults match today's pre-ADR-002 behaviour, so existing metrics keep
-- accepting late events into their own (reopened) period unchanged.
ALTER TABLE metrics ADD COLUMN IF NOT EXISTS clock_skew_tolerance_seconds INT NOT NULL DEFAULT 300;
ALTER TABLE metrics ADD COLUMN IF NOT EXISTS late_event_policy TEXT NOT NULL DEFAULT 'accept_into_open_period';

-- Events quarantined by the 'quarantine' late-event policy (ADR-002): stored
-- outside the events table (never aggregated) for manual review/replay.
-- Same envelope shape as events, plus why it was quarantined.
CREATE TABLE IF NOT EXISTS quarantined_events (
    seq             TEXT PRIMARY KEY,
    id              TEXT NOT NULL,
    source          TEXT NOT NULL,
    specversion     TEXT NOT NULL DEFAULT '1.0',
    type            TEXT NOT NULL,
    subject         TEXT NOT NULL,
    subscription_id TEXT,
    value           DECIMAL(20,10) NOT NULL,
    event_time      TIMESTAMPTZ NOT NULL,
    received_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    properties      JSONB,
    project_id      TEXT NOT NULL DEFAULT 'proj_default',
    reason          TEXT NOT NULL,
    quarantined_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_quarantined_events_project ON quarantined_events (project_id, quarantined_at);

-- Price plans (immutable versions)
CREATE TABLE IF NOT EXISTS price_plans (
    id          TEXT NOT NULL,
    version     TEXT NOT NULL,
    name        TEXT NOT NULL DEFAULT '',
    currency    TEXT NOT NULL DEFAULT 'USD',
    definition  JSONB NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (id, version)
);

-- Subscriptions
CREATE TABLE IF NOT EXISTS subscriptions (
    id              TEXT PRIMARY KEY,
    customer_id     TEXT NOT NULL,
    plan_id         TEXT NOT NULL,
    plan_version    TEXT NOT NULL,
    start_date      TIMESTAMPTZ NOT NULL,
    end_date        TIMESTAMPTZ,
    overrides       JSONB,
    billing_anchor  INTEGER,
    status          TEXT NOT NULL DEFAULT 'active',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_sub_customer ON subscriptions (customer_id);

-- Stored calculation results (audit trail)
CREATE TABLE IF NOT EXISTS calculations (
    id               TEXT PRIMARY KEY,
    customer_id      TEXT NOT NULL,
    subscription_id  TEXT NOT NULL,
    period_start     TIMESTAMPTZ NOT NULL,
    period_end       TIMESTAMPTZ NOT NULL,
    result           JSONB NOT NULL,
    checksum         TEXT NOT NULL,
    computed_at      TIMESTAMPTZ NOT NULL,
    used_for_invoice BOOLEAN DEFAULT FALSE,
    idempotency_key  TEXT UNIQUE
);

-- PostgreSQL-based event queue (SKIP LOCKED pattern)
CREATE TABLE IF NOT EXISTS event_queue (
    id          BIGSERIAL PRIMARY KEY,
    event_id    TEXT NOT NULL,
    payload     JSONB NOT NULL,
    status      TEXT NOT NULL DEFAULT 'pending',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    claimed_at  TIMESTAMPTZ,
    worker_id   TEXT
);
CREATE INDEX IF NOT EXISTS idx_queue_status ON event_queue (status, id) WHERE status = 'pending';

-- Materialized aggregates for real-time dashboards
CREATE TABLE IF NOT EXISTS usage_aggregates (
    customer_id  TEXT NOT NULL,
    metric_key   TEXT NOT NULL,
    period_start TIMESTAMPTZ NOT NULL,
    period_end   TIMESTAMPTZ NOT NULL,
    agg_value    DECIMAL(20,10) NOT NULL DEFAULT 0,
    event_count  BIGINT NOT NULL DEFAULT 0,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (customer_id, metric_key, period_start)
);

-- API keys (hashed storage only)
CREATE TABLE IF NOT EXISTS api_keys (
    id         TEXT PRIMARY KEY,
    name       TEXT NOT NULL,
    prefix     TEXT NOT NULL,
    key_hash   TEXT NOT NULL UNIQUE,
    key_type   TEXT NOT NULL DEFAULT 'secret',
    active     BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Customers
CREATE TABLE IF NOT EXISTS customers (
    id               TEXT PRIMARY KEY,
    name             TEXT NOT NULL,
    billing_provider TEXT NOT NULL DEFAULT '',
    status           TEXT NOT NULL DEFAULT 'active',
    metadata         JSONB,
    currency         TEXT NOT NULL DEFAULT 'USD',
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
-- Migration: drop per-customer billing credential columns (now org-level via settings)
ALTER TABLE customers DROP COLUMN IF EXISTS billing_enc;
ALTER TABLE customers DROP COLUMN IF EXISTS billing_env;
ALTER TABLE customers ALTER COLUMN billing_provider SET DEFAULT '';
CREATE INDEX IF NOT EXISTS idx_customers_status   ON customers(status);
CREATE INDEX IF NOT EXISTS idx_customers_provider ON customers(billing_provider);

-- Customer logos (stored in DB to keep the platform self-contained)
CREATE TABLE IF NOT EXISTS customer_logos (
    customer_id  TEXT PRIMARY KEY REFERENCES customers(id) ON DELETE CASCADE,
    content_type TEXT NOT NULL DEFAULT 'image/png',
    data         BYTEA NOT NULL,
    uploaded_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Invoices (manual and auto-generated)
-- billings JSONB holds []InvoiceSubscriptionBilling, one entry per subscription.
CREATE TABLE IF NOT EXISTS invoices (
    id               TEXT PRIMARY KEY,
    customer_id      TEXT NOT NULL,
    period_start     TIMESTAMPTZ NOT NULL,
    period_end       TIMESTAMPTZ NOT NULL,
    currency         TEXT NOT NULL DEFAULT 'USD',
    total_amount     DECIMAL(20,10) NOT NULL DEFAULT 0,
    status           TEXT NOT NULL DEFAULT 'issued',
    source           TEXT NOT NULL DEFAULT 'manual',
    billings         JSONB NOT NULL DEFAULT '[]',
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    idempotency_key  TEXT UNIQUE
);
-- For tables created before the multi-subscription refactor:
-- add the billings column and relax the NOT NULL on the now-unused legacy columns.
ALTER TABLE invoices ADD COLUMN IF NOT EXISTS billings JSONB NOT NULL DEFAULT '[]';
DO $$ BEGIN ALTER TABLE invoices ALTER COLUMN subscription_id DROP NOT NULL; EXCEPTION WHEN undefined_column THEN NULL; END $$;
DO $$ BEGIN ALTER TABLE invoices ALTER COLUMN calculation_id  DROP NOT NULL; EXCEPTION WHEN undefined_column THEN NULL; END $$;
CREATE INDEX IF NOT EXISTS idx_invoices_customer  ON invoices (customer_id);
CREATE INDEX IF NOT EXISTS idx_invoices_period    ON invoices (customer_id, period_start);
CREATE INDEX IF NOT EXISTS idx_invoices_status    ON invoices (status);

-- Invoice event log (audit trail: issued, email_sent, email_viewed, payment_charged, …)
CREATE TABLE IF NOT EXISTS invoice_events (
    id          TEXT PRIMARY KEY,
    invoice_id  TEXT NOT NULL,
    type        TEXT NOT NULL,
    actor       TEXT NOT NULL DEFAULT 'system',
    metadata    JSONB,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_invoice_events_invoice ON invoice_events (invoice_id, created_at);

-- Payment methods: tokenized payment instruments per customer.
-- Raw card data is NEVER stored. Only provider-issued tokens are kept,
-- encrypted at rest with AES-256-GCM. Display fields (last4, brand, exp)
-- are plaintext solely for UI rendering.
CREATE TABLE IF NOT EXISTS payment_methods (
    id                         TEXT PRIMARY KEY,
    customer_id                TEXT NOT NULL REFERENCES customers(id) ON DELETE CASCADE,
    provider                   TEXT NOT NULL,              -- 'stripe', 'paddle', …
    provider_customer_id_enc   TEXT,                       -- encrypted provider cus_xxx
    provider_payment_method_enc TEXT NOT NULL,             -- encrypted provider pm_xxx / token
    type                       TEXT NOT NULL DEFAULT 'card', -- card | bank_account | wallet
    display_brand              TEXT,                       -- 'visa', 'mastercard' (safe to store)
    display_last4              TEXT,                       -- last 4 digits (safe to store)
    display_exp_month          INT,
    display_exp_year           INT,
    is_default                 BOOLEAN NOT NULL DEFAULT false,
    created_at                 TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_payment_methods_customer ON payment_methods (customer_id);

-- Settings: per-page JSON config keyed by (section_name, page_name).
-- section_order / page_order control display ordering in the UI.
CREATE TABLE IF NOT EXISTS settings (
    section_name  TEXT NOT NULL,
    section_order INT  NOT NULL DEFAULT 0,
    page_name     TEXT NOT NULL,
    page_order    INT  NOT NULL DEFAULT 0,
    settings      JSONB NOT NULL DEFAULT '{}',
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (section_name, page_name)
);

-- Entitlement definitions: access rights attached to a price plan version.
-- Customers inherit entitlements from all active subscriptions (resolved at query time).
CREATE TABLE IF NOT EXISTS entitlement_definitions (
    id           TEXT PRIMARY KEY,
    plan_id      TEXT NOT NULL,
    plan_version TEXT NOT NULL,
    feature_key  TEXT NOT NULL,         -- stable slug, e.g. 'sso', 'max_seats'
    display_name TEXT NOT NULL DEFAULT '',
    type         TEXT NOT NULL,         -- 'boolean' | 'limit' | 'custom'
    value        JSONB NOT NULL,        -- true | 50 | {"rpm":1000}
    metric_key   TEXT,                  -- optional: ties a 'limit' to usage_aggregates
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (plan_id, plan_version, feature_key)
);
CREATE INDEX IF NOT EXISTS idx_entitlements_plan    ON entitlement_definitions (plan_id, plan_version);
CREATE INDEX IF NOT EXISTS idx_entitlements_feature ON entitlement_definitions (feature_key);

-- ── Project namespacing: add project_id to all core tables ──────────────────
-- All columns default to 'proj_default' so existing rows stay valid.
-- Indexes added after the column to allow the migration to run idempotently
-- (the index creation is a no-op if it already exists).
ALTER TABLE api_keys             ADD COLUMN IF NOT EXISTS project_id TEXT NOT NULL DEFAULT 'proj_default' REFERENCES projects(id);
ALTER TABLE customers            ADD COLUMN IF NOT EXISTS project_id TEXT NOT NULL DEFAULT 'proj_default' REFERENCES projects(id);
ALTER TABLE metrics              ADD COLUMN IF NOT EXISTS project_id TEXT NOT NULL DEFAULT 'proj_default' REFERENCES projects(id);
ALTER TABLE price_plans          ADD COLUMN IF NOT EXISTS project_id TEXT NOT NULL DEFAULT 'proj_default' REFERENCES projects(id);
ALTER TABLE subscriptions        ADD COLUMN IF NOT EXISTS project_id TEXT NOT NULL DEFAULT 'proj_default' REFERENCES projects(id);
ALTER TABLE calculations         ADD COLUMN IF NOT EXISTS project_id TEXT NOT NULL DEFAULT 'proj_default' REFERENCES projects(id);
ALTER TABLE invoices             ADD COLUMN IF NOT EXISTS project_id TEXT NOT NULL DEFAULT 'proj_default' REFERENCES projects(id);
ALTER TABLE invoice_events       ADD COLUMN IF NOT EXISTS project_id TEXT NOT NULL DEFAULT 'proj_default';
ALTER TABLE entitlement_definitions ADD COLUMN IF NOT EXISTS project_id TEXT NOT NULL DEFAULT 'proj_default' REFERENCES projects(id);
ALTER TABLE usage_aggregates     ADD COLUMN IF NOT EXISTS project_id TEXT NOT NULL DEFAULT 'proj_default';

-- Two projects may use the same customer id and metric key, so the aggregate
-- row is identified within a project. Replaces the original
-- (customer_id, metric_key, period_start) key; skipped when already replaced.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_index i
        JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
        WHERE i.indrelid = 'usage_aggregates'::regclass AND i.indisprimary AND a.attname = 'project_id'
    ) THEN
        ALTER TABLE usage_aggregates DROP CONSTRAINT usage_aggregates_pkey;
        ALTER TABLE usage_aggregates ADD PRIMARY KEY (project_id, customer_id, metric_key, period_start);
    END IF;
END $$;
ALTER TABLE settings             ADD COLUMN IF NOT EXISTS project_id TEXT NOT NULL DEFAULT 'proj_default' REFERENCES projects(id);

-- Settings belong to a project, and the upsert targets
-- (section_name, page_name, project_id). The original key did not include the
-- project, so every save failed with "no unique constraint matches". Replaced
-- once; skipped when the key already contains project_id.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_index i
        JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
        WHERE i.indrelid = 'settings'::regclass AND i.indisprimary AND a.attname = 'project_id'
    ) THEN
        ALTER TABLE settings DROP CONSTRAINT settings_pkey;
        ALTER TABLE settings ADD PRIMARY KEY (project_id, section_name, page_name);
    END IF;
END $$;

-- Composite indexes for efficient per-project queries on high-volume tables.
-- events.project_id is declared directly in the CREATE TABLE above (ADR-005 rebuild).
-- audit_logs.project_id/index are added further down, after audit_logs is created
-- (this migration previously referenced audit_logs here before its CREATE TABLE
-- ran, which fails on a fresh database — fixed as part of the ADR-005 migration).
CREATE INDEX IF NOT EXISTS idx_customers_project       ON customers (project_id, status);
CREATE INDEX IF NOT EXISTS idx_subscriptions_project   ON subscriptions (project_id, customer_id);
CREATE INDEX IF NOT EXISTS idx_invoices_project        ON invoices (project_id, customer_id);
CREATE INDEX IF NOT EXISTS idx_metrics_project         ON metrics (project_id);
CREATE INDEX IF NOT EXISTS idx_price_plans_project     ON price_plans (project_id, id);
CREATE INDEX IF NOT EXISTS idx_api_keys_project        ON api_keys (project_id);

-- Plan version metadata: scheduling, changelog, and deprecation.
-- All columns are additive; existing rows simply have NULLs.
ALTER TABLE price_plans ADD COLUMN IF NOT EXISTS effective_from TIMESTAMPTZ;
ALTER TABLE price_plans ADD COLUMN IF NOT EXISTS changelog      TEXT;
ALTER TABLE price_plans ADD COLUMN IF NOT EXISTS deprecated_at  TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS idx_price_plans_effective ON price_plans (effective_from) WHERE effective_from IS NOT NULL;

-- Subscription amendments: scheduled lifecycle changes applied by the worker.
CREATE TABLE IF NOT EXISTS subscription_amendments (
    id                   TEXT PRIMARY KEY,
    subscription_id      TEXT NOT NULL REFERENCES subscriptions(id),
    type                 TEXT NOT NULL,                          -- plan_change | override_update | pause | resume | cancel
    status               TEXT NOT NULL DEFAULT 'scheduled',     -- scheduled | applied | cancelled
    effective_at         TIMESTAMPTZ NOT NULL,
    apply_at_period_end  BOOLEAN NOT NULL DEFAULT false,
    payload              JSONB NOT NULL DEFAULT '{}',
    applied_at           TIMESTAMPTZ,
    cancelled_at         TIMESTAMPTZ,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_amendments_subscription ON subscription_amendments (subscription_id, status);
CREATE INDEX IF NOT EXISTS idx_amendments_pending      ON subscription_amendments (effective_at) WHERE status = 'scheduled';

-- Centralized audit log for all non-invoice mutating operations.
-- Complements invoice_events (which covers the invoice lifecycle only).
-- Written asynchronously via the audit.Writer batch goroutine.
CREATE TABLE IF NOT EXISTS audit_logs (
    id          TEXT PRIMARY KEY,
    event_type  TEXT NOT NULL,         -- e.g. 'customer.created', 'metric.deactivated'
    entity_type TEXT NOT NULL,         -- e.g. 'customer', 'metric', 'subscription'
    entity_id   TEXT NOT NULL,         -- primary key of the affected row
    actor       TEXT NOT NULL DEFAULT 'system',
    metadata    JSONB,                 -- optional context (provider, plan_id, …)
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_audit_logs_entity   ON audit_logs (entity_type, entity_id, created_at);
CREATE INDEX IF NOT EXISTS idx_audit_logs_type     ON audit_logs (event_type, created_at);
CREATE INDEX IF NOT EXISTS idx_audit_logs_created  ON audit_logs (created_at);

-- project_id + index for audit_logs, moved here (after CREATE TABLE) from the
-- project-namespacing block above, which ran before this table existed.
ALTER TABLE audit_logs ADD COLUMN IF NOT EXISTS project_id TEXT NOT NULL DEFAULT 'proj_default';
CREATE INDEX IF NOT EXISTS idx_audit_logs_project ON audit_logs (project_id, created_at);

-- ADR-004: hash-chained ledger. seq gives an unambiguous append order
-- (created_at alone can tie); prev_hash/hash form the chain, computed by
-- audit.Writer via audit.ComputeChainHash and re-derivable (never trusted
-- as-is) by GET /v1/audit-logs/verify.
-- metadata moves JSONB -> TEXT: JSONB silently reformats (key order,
-- whitespace) on storage, which would make the byte-exact hash computed at
-- write time unreproducible on read-back. TEXT preserves the original bytes.
-- No functionality is lost — nothing queries metadata via JSONB operators.
ALTER TABLE audit_logs ADD COLUMN IF NOT EXISTS seq BIGSERIAL;
ALTER TABLE audit_logs ADD COLUMN IF NOT EXISTS prev_hash TEXT NOT NULL DEFAULT '';
ALTER TABLE audit_logs ADD COLUMN IF NOT EXISTS hash TEXT NOT NULL DEFAULT '';
ALTER TABLE audit_logs ALTER COLUMN metadata TYPE TEXT USING metadata::text;
CREATE UNIQUE INDEX IF NOT EXISTS idx_audit_logs_seq ON audit_logs (seq);

-- ADR-006: first-class outcome/agentic billing. kind distinguishes plain
-- usage counters (default, matches pre-ADR-006 behaviour) from outcome
-- events, whose properties are validated as domain.OutcomePayload at
-- ingest time instead of accepted as free-form JSON.
ALTER TABLE metrics ADD COLUMN IF NOT EXISTS kind TEXT NOT NULL DEFAULT 'counter';

-- Webhooks: outbound event delivery (interop surface, Phase 5). secret_enc is
-- AES-256-GCM encrypted (internal/encryption) with the server's encryption
-- key — the server needs the plaintext back to compute HMAC signatures at
-- delivery time, so (unlike api_keys) this cannot be hash-only.
CREATE TABLE IF NOT EXISTS webhook_subscriptions (
    id          TEXT PRIMARY KEY,
    project_id  TEXT NOT NULL DEFAULT 'proj_default',
    url         TEXT NOT NULL,
    secret_enc  TEXT NOT NULL,
    event_types TEXT[] NOT NULL,
    active      BOOLEAN NOT NULL DEFAULT TRUE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_webhook_subs_project ON webhook_subscriptions (project_id, active);

-- One row per (subscription, event) delivery attempt cycle. Mirrors the
-- event_queue SKIP LOCKED claim pattern, with retry/backoff/DLQ fields the
-- generic queue.Queue interface doesn't model (attempt_count, next_attempt_at).
CREATE TABLE IF NOT EXISTS webhook_deliveries (
    id              BIGSERIAL PRIMARY KEY,
    subscription_id TEXT NOT NULL REFERENCES webhook_subscriptions(id) ON DELETE CASCADE,
    event_type      TEXT NOT NULL,
    payload         JSONB NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending', -- pending | processing | delivered | dead_letter
    attempt_count   INT NOT NULL DEFAULT 0,
    max_attempts    INT NOT NULL DEFAULT 8,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_error      TEXT NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    delivered_at    TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_due ON webhook_deliveries (status, next_attempt_at) WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS idx_webhook_deliveries_sub ON webhook_deliveries (subscription_id, id DESC);
-- ── Idempotency authority and reliable queue (docs: knowledge/03, section 5) ──
-- The (project_id, key_hash) primary key is the single arbiter of whether an
-- event is new. payload_hash lets a reused id carrying different content be
-- reported as a conflict instead of being silently dropped; event_time is kept
-- so the purge job and the closed-period guard can reason about key age.
ALTER TABLE idempotency_keys ADD COLUMN IF NOT EXISTS payload_hash TEXT;
ALTER TABLE idempotency_keys ADD COLUMN IF NOT EXISTS event_time   TIMESTAMPTZ;

-- Queue rows are claimed and removed inside the worker's transaction, so a
-- crash rolls them back to pending instead of leaving them 'processing'. A
-- failing message is retried (attempts) and finally marked dead, never
-- silently dropped.
ALTER TABLE event_queue ADD COLUMN IF NOT EXISTS attempts   INT  NOT NULL DEFAULT 0;
ALTER TABLE event_queue ADD COLUMN IF NOT EXISTS last_error TEXT;

-- Events that reused an id with different content. The original event is kept;
-- this table is the evidence for the 409 reported to the producer.
CREATE TABLE IF NOT EXISTS ingest_anomalies (
    id                BIGSERIAL PRIMARY KEY,
    project_id        TEXT NOT NULL,
    source            TEXT NOT NULL,
    event_id          TEXT NOT NULL,
    kind              TEXT NOT NULL,              -- payload_conflict
    existing_hash     TEXT,
    incoming_hash     TEXT,
    payload           JSONB NOT NULL,
    detected_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_ingest_anomalies_project ON ingest_anomalies (project_id, detected_at DESC);

-- A GIN index on events.properties was removed. No query uses it: the only
-- filter on properties is properties->>'outcome_type' = $1, which a default
-- jsonb GIN index cannot serve, and it cost 12-20% of ingest throughput on
-- events that carry dimensions (measured, see bench/README.md). Outcome
-- listings use this partial expression index instead, which only outcome
-- events pay for.
DROP INDEX IF EXISTS idx_events_properties_gin;

-- Index set of the partitioned events table. Deterministic on every install
-- (the earlier CREATE INDEX statements ran against the table that is replaced
-- by partitioning, so a fresh install had no (subject, type, event_time) index
-- until its second start).
--
--   idx_events_usage         the exact-usage query WHERE subject AND type AND
--                            project_id AND event_time range, used by invoicing
--                            and verify. Built online, outside this script
--                            (online.go), because an index on a partitioned
--                            table built here would block ingest for the whole
--                            build. It replaced idx_events_subject_type
--                            (subject, type, event_time), which online.go drops
--                            once the new index is valid.
--   dropped: idx_events_project (project_id, subject, type, event_time) is
--            covered by idx_events_subject_type for every query the code runs
--            (project is a cheap filter on one customer's rows), and
--            idx_events_time / idx_events_subscription serve no hot query.
--            Fewer indexes is faster ingest: dropping idx_events_project alone
--            raised batch ingest 7-10% in bench/README.md.

-- ADR-020 (knowledge/05): binary keys. key_hash and payload_hash were hex text
-- (64 and 32 bytes plus headers); they become the first 16 bytes of the same
-- SHA-256 as bytea. The key index is about a quarter of its former size, and the
-- created_at index (used only by the retention purge, which scans in arrival
-- order) becomes a BRIN. One-time rewrite, guarded by the column type, in the
-- same transaction as the swap, so a restart cannot see half of it.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.columns
               WHERE table_name = 'idempotency_keys' AND column_name = 'key_hash' AND data_type = 'text')
    THEN
        CREATE TABLE idempotency_keys_bin (
            project_id   TEXT        NOT NULL DEFAULT 'proj_default',
            key_hash     BYTEA       NOT NULL,
            event_id     TEXT        NOT NULL,
            created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            payload_hash BYTEA,
            event_time   TIMESTAMPTZ,
            PRIMARY KEY (project_id, key_hash)
        );
        INSERT INTO idempotency_keys_bin (project_id, key_hash, event_id, created_at, payload_hash, event_time)
        SELECT project_id, decode(left(key_hash, 32), 'hex'), event_id, created_at,
               CASE WHEN payload_hash IS NULL OR payload_hash = '' THEN NULL ELSE decode(payload_hash, 'hex') END,
               event_time
          FROM idempotency_keys
         ORDER BY created_at
        ON CONFLICT DO NOTHING;
        DROP TABLE idempotency_keys;
        ALTER TABLE idempotency_keys_bin RENAME TO idempotency_keys;
        ALTER INDEX idempotency_keys_bin_pkey RENAME TO idempotency_keys_pkey;
        CREATE INDEX idx_idemp_created ON idempotency_keys USING brin (created_at);
    END IF;
END $$;

-- ADR-020 (knowledge/05): events is append-only. The unique key repeated what
-- idempotency_keys already decides (the key claim and the insert share one
-- transaction), and its index was a quarter of the insert cost. Proof that
-- the key table is the sole arbiter: test/ingest_guarantees_test.go.
DO $$
DECLARE c RECORD;
BEGIN
    FOR c IN SELECT conname FROM pg_constraint
             WHERE conrelid = 'events'::regclass AND contype = 'u'
    LOOP
        EXECUTE format('ALTER TABLE events DROP CONSTRAINT %I', c.conname);
    END LOOP;
END $$;
DROP INDEX IF EXISTS idx_events_project;
DROP INDEX IF EXISTS idx_events_time;
DROP INDEX IF EXISTS idx_events_subscription;
CREATE INDEX IF NOT EXISTS idx_events_outcome_type ON events ((properties->>'outcome_type'), event_time)
    WHERE (properties->>'outcome_type') IS NOT NULL;

-- ── Budgets, alerts and prepaid wallets (knowledge/02: M8, S1) ───────────────
-- A budget is a usage limit for one customer and metric per calendar month.
-- thresholds are percentages; an alert fires once per threshold per month
-- (budget_alerts primary key). hard_cap asks callers of the decision API to
-- deny once the limit is reached.
CREATE TABLE IF NOT EXISTS budgets (
    id          TEXT PRIMARY KEY,
    project_id  TEXT NOT NULL DEFAULT 'proj_default' REFERENCES projects(id),
    customer_id TEXT NOT NULL,
    metric_key  TEXT NOT NULL,
    limit_value DECIMAL(20,10) NOT NULL CHECK (limit_value > 0),
    thresholds  INT[] NOT NULL DEFAULT '{50,80,100}',
    hard_cap    BOOLEAN NOT NULL DEFAULT false,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (project_id, customer_id, metric_key)
);
CREATE TABLE IF NOT EXISTS budget_alerts (
    budget_id    TEXT NOT NULL REFERENCES budgets(id) ON DELETE CASCADE,
    period_start TIMESTAMPTZ NOT NULL,
    threshold    INT NOT NULL,
    usage_value  DECIMAL(20,10) NOT NULL,
    fired_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (budget_id, period_start, threshold)
);

-- The wallet balance is the sum of its ledger. The ledger is append-only:
-- grants are positive, debits negative, corrections are new rows. A reference
-- makes a grant or debit idempotent per project and customer.
CREATE TABLE IF NOT EXISTS wallet_ledger (
    id          BIGSERIAL PRIMARY KEY,
    project_id  TEXT NOT NULL DEFAULT 'proj_default' REFERENCES projects(id),
    customer_id TEXT NOT NULL,
    kind        TEXT NOT NULL CHECK (kind IN ('grant', 'debit', 'adjustment')),
    amount      DECIMAL(20,6) NOT NULL CHECK (amount <> 0),
    currency    TEXT NOT NULL DEFAULT 'EUR',
    reference   TEXT,
    note        TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_wallet_ledger_reference
    ON wallet_ledger (project_id, customer_id, reference) WHERE reference IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_wallet_ledger_customer ON wallet_ledger (project_id, customer_id, id DESC);

-- The running balance of each wallet, kept by a trigger on the ledger so
-- every writer (the wallets service, the portability import, a correction
-- typed in psql) keeps it right. A balance read is then one primary-key
-- lookup instead of a sum over the customer's whole ledger. The ledger stays
-- the source of truth: currency is the greatest currency in the ledger and
-- entries its row count, exactly what the sum query returned, and a row
-- exists only while the wallet has entries.
CREATE TABLE IF NOT EXISTS wallet_balances (
    project_id  TEXT    NOT NULL,
    customer_id TEXT    NOT NULL,
    balance     NUMERIC NOT NULL,
    currency    TEXT    NOT NULL,
    entries     BIGINT  NOT NULL,
    PRIMARY KEY (project_id, customer_id)
);

-- The triggers are per statement, with transition tables: a row trigger
-- would update the same balance row once per ledger row, and many updates of
-- one row inside one transaction grow its version chain, which makes a bulk
-- load quadratic. Rows are applied in key order so two statements touching
-- the same wallets lock them in the same order.
CREATE OR REPLACE FUNCTION wallet_ledger_added() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO wallet_balances AS b (project_id, customer_id, balance, currency, entries)
    SELECT project_id, customer_id, sum(amount), max(currency), count(*)
      FROM added GROUP BY project_id, customer_id ORDER BY project_id, customer_id
    ON CONFLICT (project_id, customer_id) DO UPDATE
       SET balance  = b.balance + EXCLUDED.balance,
           currency = GREATEST(b.currency, EXCLUDED.currency),
           entries  = b.entries + EXCLUDED.entries;
    RETURN NULL;
END $$;

-- Updates and deletes are not part of the append-only ledger's design, but an
-- operator might make one: the wallets they touch are recomputed from the
-- ledger.
CREATE OR REPLACE FUNCTION wallet_balance_recompute(keys TEXT[][]) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM wallet_balances b
     USING unnest(keys[:][1:1], keys[:][2:2]) AS k(p, c)
     WHERE b.project_id = k.p AND b.customer_id = k.c;
    INSERT INTO wallet_balances (project_id, customer_id, balance, currency, entries)
    SELECT l.project_id, l.customer_id, sum(l.amount), max(l.currency), count(*)
      FROM wallet_ledger l
      JOIN unnest(keys[:][1:1], keys[:][2:2]) AS k(p, c) ON l.project_id = k.p AND l.customer_id = k.c
     GROUP BY l.project_id, l.customer_id
     ORDER BY l.project_id, l.customer_id;
END $$;

CREATE OR REPLACE FUNCTION wallet_ledger_changed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM wallet_balance_recompute(ARRAY(
        SELECT ARRAY[project_id, customer_id] FROM (
            SELECT project_id, customer_id FROM removed
            UNION
            SELECT project_id, customer_id FROM added) k
         ORDER BY 1));
    RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION wallet_ledger_removed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM wallet_balance_recompute(ARRAY(
        SELECT DISTINCT ARRAY[project_id, customer_id] FROM removed ORDER BY 1));
    RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION wallet_ledger_truncated() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM wallet_balances;
    RETURN NULL;
END $$;

-- Installed once, together with the backfill. The lock keeps ledger writes
-- out between the backfill and the triggers, so none is missed or counted
-- twice; it is held only for the length of this migration.
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_trigger
                    WHERE tgrelid = 'wallet_ledger'::regclass AND tgname = 'wallet_ledger_added') THEN
        LOCK TABLE wallet_ledger IN SHARE ROW EXCLUSIVE MODE;
        DROP TRIGGER IF EXISTS wallet_ledger_changed   ON wallet_ledger;
        DROP TRIGGER IF EXISTS wallet_ledger_removed   ON wallet_ledger;
        DROP TRIGGER IF EXISTS wallet_ledger_truncated ON wallet_ledger;
        DELETE FROM wallet_balances;
        INSERT INTO wallet_balances (project_id, customer_id, balance, currency, entries)
        SELECT project_id, customer_id, sum(amount), max(currency), count(*)
          FROM wallet_ledger GROUP BY project_id, customer_id;
        CREATE TRIGGER wallet_ledger_added AFTER INSERT ON wallet_ledger
            REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION wallet_ledger_added();
        CREATE TRIGGER wallet_ledger_changed AFTER UPDATE ON wallet_ledger
            REFERENCING OLD TABLE AS removed NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION wallet_ledger_changed();
        CREATE TRIGGER wallet_ledger_removed AFTER DELETE ON wallet_ledger
            REFERENCING OLD TABLE AS removed FOR EACH STATEMENT EXECUTE FUNCTION wallet_ledger_removed();
        CREATE TRIGGER wallet_ledger_truncated AFTER TRUNCATE ON wallet_ledger
            FOR EACH STATEMENT EXECUTE FUNCTION wallet_ledger_truncated();
    END IF;
END $$;

-- ── SQL connector (knowledge/02, S5) ─────────────────────────────────────────
-- A saved query against another database, polled on an interval. The
-- connection string is stored encrypted. cursor_value is the position of the
-- last row read, as text.
CREATE TABLE IF NOT EXISTS sql_sources (
    id               TEXT PRIMARY KEY,
    project_id       TEXT NOT NULL DEFAULT 'proj_default' REFERENCES projects(id),
    name             TEXT NOT NULL,
    dsn_enc          TEXT NOT NULL,
    query            TEXT NOT NULL,
    cursor_column    TEXT NOT NULL,
    mapping          JSONB NOT NULL,
    interval_seconds INT NOT NULL DEFAULT 60 CHECK (interval_seconds >= 5),
    batch_size       INT NOT NULL DEFAULT 1000 CHECK (batch_size BETWEEN 1 AND 10000),
    cursor_value     TEXT,
    active           BOOLEAN NOT NULL DEFAULT true,
    last_run_at      TIMESTAMPTZ,
    last_error       TEXT,
    last_rows        BIGINT NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (project_id, name)
);

-- ── Legal invoice numbers (knowledge/02, D7) ─────────────────────────────────
-- One continuous series per project. The number is assigned in the issuing
-- transaction under the counter row's lock, so there are no gaps, and it is
-- never reused (a voided invoice keeps its number).
CREATE TABLE IF NOT EXISTS invoice_counters (
    project_id TEXT NOT NULL,
    series     TEXT NOT NULL,
    next_value BIGINT NOT NULL DEFAULT 1,
    PRIMARY KEY (project_id, series)
);
ALTER TABLE invoices ADD COLUMN IF NOT EXISTS number TEXT;
-- Prepaid credit drawn down when the invoice is charged. credit_attempt numbers
-- the attempts so each debit reference is unique and a failed card charge can retry.
ALTER TABLE invoices ADD COLUMN IF NOT EXISTS credit_applied DECIMAL(20,6) NOT NULL DEFAULT 0;
ALTER TABLE invoices ADD COLUMN IF NOT EXISTS credit_attempt INT NOT NULL DEFAULT 0;
-- Invoices issued before numbering existed are numbered once, in issue order.
DO $$
DECLARE p RECORD; first_n BIGINT; cnt BIGINT;
BEGIN
    FOR p IN SELECT DISTINCT project_id FROM invoices WHERE number IS NULL LOOP
        SELECT next_value INTO first_n FROM invoice_counters WHERE project_id = p.project_id AND series = 'invoice';
        IF first_n IS NULL THEN first_n := 1; END IF;
        WITH numbered AS (
            SELECT id, first_n - 1 + row_number() OVER (ORDER BY created_at, id) AS n
              FROM invoices WHERE project_id = p.project_id AND number IS NULL
        )
        UPDATE invoices i SET number = 'INV-' || lpad(numbered.n::text, 6, '0')
          FROM numbered WHERE i.id = numbered.id;
        GET DIAGNOSTICS cnt = ROW_COUNT;
        INSERT INTO invoice_counters (project_id, series, next_value) VALUES (p.project_id, 'invoice', first_n + cnt)
        ON CONFLICT (project_id, series) DO UPDATE SET next_value = first_n + cnt;
    END LOOP;
END $$;
CREATE UNIQUE INDEX IF NOT EXISTS idx_invoices_number ON invoices (project_id, number) WHERE number IS NOT NULL;

-- ── Credit notes (knowledge/02, M12; decision D7) ────────────────────────────
-- An issued invoice is never edited or reused. A correction is a credit note
-- with its own number, from its own gapless series (invoice_counters, series
-- 'credit_note'), that names the invoice it corrects.
CREATE TABLE IF NOT EXISTS credit_notes (
    id           TEXT PRIMARY KEY,
    project_id   TEXT NOT NULL DEFAULT 'proj_default' REFERENCES projects(id),
    number       TEXT NOT NULL,
    invoice_id   TEXT NOT NULL REFERENCES invoices(id),
    customer_id  TEXT NOT NULL,
    reason       TEXT NOT NULL,
    currency     TEXT NOT NULL,
    period_start TIMESTAMPTZ NOT NULL,
    period_end   TIMESTAMPTZ NOT NULL,
    lines        JSONB NOT NULL,
    net_amount   DECIMAL(20,6) NOT NULL CHECK (net_amount > 0),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_credit_notes_number ON credit_notes (project_id, number);
CREATE INDEX IF NOT EXISTS idx_credit_notes_invoice ON credit_notes (invoice_id);

-- ── File drop connector ──────────────────────────────────────────────────────
-- A folder under events.file_drop_root that is watched for .ndjson, .jsonl and
-- .json files. folder is a single name, never a path, and is unique across
-- projects because files are moved out of it once read.
CREATE TABLE IF NOT EXISTS file_sources (
    id               TEXT PRIMARY KEY,
    project_id       TEXT NOT NULL DEFAULT 'proj_default' REFERENCES projects(id),
    name             TEXT NOT NULL,
    folder           TEXT NOT NULL UNIQUE,
    mapping          JSONB NOT NULL,
    interval_seconds INT NOT NULL DEFAULT 10 CHECK (interval_seconds >= 2),
    active           BOOLEAN NOT NULL DEFAULT true,
    last_run_at      TIMESTAMPTZ,
    last_error       TEXT,
    last_files       INT NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (project_id, name)
);

-- ── Identifiers are unique per project ───────────────────────────────────────
-- Metric keys, plan ids and customer ids belong to a project: two projects may both have "llm_tokens"
-- or "cust_acme", and one project can never learn that another uses an id (no cross-project 409).
-- Foreign keys to customers(id) cannot survive that, so the child tables carry the project instead.
ALTER TABLE customer_logos  ADD COLUMN IF NOT EXISTS project_id TEXT NOT NULL DEFAULT 'proj_default';
ALTER TABLE payment_methods ADD COLUMN IF NOT EXISTS project_id TEXT NOT NULL DEFAULT 'proj_default';
DO $$
DECLARE r record;
BEGIN
    FOR r IN SELECT conrelid::regclass AS tbl, conname FROM pg_constraint
              WHERE contype = 'f' AND confrelid = 'customers'::regclass LOOP
        EXECUTE format('ALTER TABLE %s DROP CONSTRAINT %I', r.tbl, r.conname);
    END LOOP;

    IF (SELECT array_length(conkey, 1) FROM pg_constraint WHERE conrelid = 'customers'::regclass AND contype = 'p') = 1 THEN
        UPDATE customer_logos  l SET project_id = c.project_id FROM customers c WHERE c.id = l.customer_id;
        UPDATE payment_methods p SET project_id = c.project_id FROM customers c WHERE c.id = p.customer_id;
        ALTER TABLE customers DROP CONSTRAINT customers_pkey;
        ALTER TABLE customers ADD PRIMARY KEY (project_id, id);
    END IF;
    IF (SELECT array_length(conkey, 1) FROM pg_constraint WHERE conrelid = 'customer_logos'::regclass AND contype = 'p') = 1 THEN
        ALTER TABLE customer_logos DROP CONSTRAINT customer_logos_pkey;
        ALTER TABLE customer_logos ADD PRIMARY KEY (project_id, customer_id);
    END IF;
    IF (SELECT array_length(conkey, 1) FROM pg_constraint WHERE conrelid = 'metrics'::regclass AND contype = 'p') = 1 THEN
        ALTER TABLE metrics DROP CONSTRAINT metrics_pkey;
        ALTER TABLE metrics ADD PRIMARY KEY (project_id, key);
    END IF;
    IF (SELECT array_length(conkey, 1) FROM pg_constraint WHERE conrelid = 'price_plans'::regclass AND contype = 'p') = 2 THEN
        ALTER TABLE price_plans DROP CONSTRAINT price_plans_pkey;
        ALTER TABLE price_plans ADD PRIMARY KEY (project_id, id, version);
    END IF;
END $$;
CREATE INDEX IF NOT EXISTS idx_payment_methods_project_customer ON payment_methods (project_id, customer_id);

-- idx_usage_agg_project duplicated the primary key of usage_aggregates column
-- for column, so every group commit maintained two identical B-trees on the
-- most written table besides events (audit D-01). pg_stat_user_indexes showed
-- no scans of it under the benchmark (knowledge/performance/benchmarks/00-baseline);
-- the primary key serves every lookup it could. To restore it:
--   CREATE INDEX CONCURRENTLY idx_usage_agg_project
--     ON usage_aggregates (project_id, customer_id, metric_key, period_start);
DROP INDEX IF EXISTS idx_usage_agg_project;
`

// Run executes all DDL migrations idempotently, then the online index builds
// (BuildIndexes), and returns when both are done.
func Run(ctx context.Context, pool *pgxpool.Pool) error {
	if err := RunSchema(ctx, pool); err != nil {
		return err
	}
	return BuildIndexes(ctx, pool)
}

// RunSchema executes the DDL migration script idempotently, without the online
// index builds. The server runs those in the background (BuildIndexes) so a
// long build on a large database does not hold up its start.
func RunSchema(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, migrationSQL)
	return err
}
