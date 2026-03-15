// Package migrations runs idempotent DDL migrations against the database.
package migrations

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

const migrationSQL = `
-- Idempotency: deduplicate events within a time window
CREATE TABLE IF NOT EXISTS idempotency_keys (
    key_hash    TEXT PRIMARY KEY,
    event_id    TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_idemp_created ON idempotency_keys (created_at);

-- Core events table
CREATE TABLE IF NOT EXISTS events (
    id              TEXT PRIMARY KEY,
    customer_id     TEXT NOT NULL,
    subscription_id TEXT,
    metric_key      TEXT NOT NULL,
    value           DECIMAL(20,10) NOT NULL,
    timestamp       TIMESTAMPTZ NOT NULL,
    received_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    properties      JSONB,
    idempotency_key TEXT NOT NULL UNIQUE
);
CREATE INDEX IF NOT EXISTS idx_events_customer_metric ON events (customer_id, metric_key, timestamp);
CREATE INDEX IF NOT EXISTS idx_events_subscription ON events (subscription_id, metric_key, timestamp);
CREATE INDEX IF NOT EXISTS idx_events_timestamp ON events (timestamp);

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
    billing_provider TEXT NOT NULL,
    billing_env      TEXT NOT NULL,
    billing_enc      TEXT NOT NULL,
    status           TEXT NOT NULL DEFAULT 'active',
    metadata         JSONB,
    currency         TEXT NOT NULL DEFAULT 'USD',
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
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
`

// Run executes all DDL migrations idempotently.
func Run(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, migrationSQL)
	return err
}
