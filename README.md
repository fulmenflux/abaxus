# ABAXUS

**Usage-based metering and billing, built to run where your data already lives.**

ABAXUS is the metering and billing engine for teams selling on consumption, API calls, seats, or agent/outcome-based pricing. It ingests events at scale, meters them correctly, prices them, invoices them, and hands you an audit trail you can defend to a customer, an auditor, or a regulator — all from a single Go binary backed by PostgreSQL.

If you have evaluated OpenMeter or Lago and stalled on "now I need to run Kafka and ClickHouse" or "now I need Postgres *and* Redis *and* five services," ABAXUS is built for that exact moment.

---

## Why engineering leaders pick ABAXUS

**One binary, one dependency.** The core requires PostgreSQL — nothing else. No Kafka, no ClickHouse, no Redis to stand up, patch, back up, and staff for. `docker run` gets you a working billing engine. Fewer moving parts is fewer things that page someone at 2am.

**Metering accuracy at volume, not just at demo scale.** Events meter on `event_time`, not `ingest_time`, with explicit clock-skew tolerance and a configurable late-event policy (`accept_into_open_period` | `route_to_next_period` | `reject` | `quarantine`). Idempotency is enforced by a Postgres constraint on `(tenant_id, source, id)` — unbounded within your retention window, not a memory-bounded dedup buffer that silently double-bills on a late retry. A built-in `POST /v1/usage/verify` endpoint recomputes usage from raw events and reports drift against the materialized aggregate on demand, so "why is this invoice this number" is a query, not an incident.

**Modular ingestion, not a single funnel.** REST, CloudEvents (`application/cloudevents+json`), OpenTelemetry (OTLP), and an optional Kafka subscriber all feed the same ingestion pipeline. Add a connector without touching pricing, invoicing, or entitlements. Outcome-based events (resolved tickets, completed agent runs, model invocations) are first-class metric semantics, not a counter workaround — relevant if any part of what you bill for is an AI agent or automation outcome rather than a raw request count.

**Data sovereignty by architecture, not by policy.** Because the core is one binary against Postgres, it runs co-located with your events and your customers' data — in your own Kubernetes cluster, your own VPC, or your own region — with nothing required to cross a vendor boundary to compute a bill. For engineering and security leadership evaluating vendors under the EU **NIS2 directive**, or any regime that scrutinizes where billing and usage data physically sits and who can access it, that's a structural answer, not a compliance questionnaire answer.

**An honest open-core boundary.** The OSS core is complete through invoicing and payments — metrics, versioned price plans, customers, subscriptions, multi-source ingestion, pricing, single/bulk invoicing, Stripe/Adyen/Worldpay payments, entitlements, plan/subscription versioning, webhooks, an append-only hash-chained audit ledger, and usage export. You are not paying to unlock SSO or a UI that should have shipped for free. The commercial layer sells assurance and finance-grade value (continuous reconciliation, revenue recognition, multi-region federation) on top of a core that already runs a real billing operation unaided.

---

## Deployment options

Pick the one that matches your operating model — the core binary and its guarantees don't change between them.

| Option | What you run | Best for |
|---|---|---|
| **Single binary** | `abaxus-api` + PostgreSQL | Fastest path to production; smallest footprint; the reference deployment |
| **Docker / docker-compose** | Container image + Postgres container | Local dev, staging, small production deployments |
| **Kubernetes (Helm)** | `charts/abaxus-api` — Deployment + HA-ready Postgres work queue, `FOR UPDATE SKIP LOCKED` claim pattern so replicas never double-process | Teams standardizing on k8s; horizontal scale-out of stateless API replicas |
| **Dedicated managed environment** | ABAXUS deployed into your own cloud account/region, isolated from shared infrastructure | Regulated or sovereignty-sensitive workloads (NIS2, sector-specific data-residency rules) where "same cluster, same region, same account as our own systems" is a requirement, not a preference |

Optional components — a Kafka ingest subscriber for very high-volume fan-in, and an analytical `UsageReader` adapter (DuckDB/ClickHouse) for the largest tenants — sit behind the same interfaces and are never required to run the product.

### Quick start

```bash
docker compose up
```

```bash
helm install abaxus ./charts/abaxus-api
```

Full configuration reference: [`abaxus.example.yaml`](abaxus.example.yaml). Operational guidance (partitioning, retention, backups, `/healthz` `/readyz` `/metrics`): [`docs/operations.md`](docs/operations.md).

---

## Configuration

Every setting has a YAML key, an environment variable, and a built-in default. Precedence, highest to lowest: **environment variables** → **YAML file/inline text** → **built-in defaults**. Secrets (`DATABASE_URL`, `API_MASTER_KEY`, `ENCRYPTION_KEY`) should always come from the environment or a secrets manager, never committed to YAML.

### Binary / bare-metal / docker-compose

```bash
abaxus-api --config /etc/abaxus/abaxus.yaml
# or
abaxus-api --config-text "$(cat config-snippet.yaml)"
```

The annotated reference for every key — HTTP server, PostgreSQL connection, security keys, event pipeline (batch limits, dedup window, partition retention), event store backend (`postgres` | `timescaledb` | `clickhouse`), internal queue backend (`postgres` | `kafka`), and the optional external Kafka ingest subscriber — lives in [`abaxus.example.yaml`](abaxus.example.yaml). Minimal example:

```yaml
server:
  port: "8080"
  log_level: info
database:
  url: "postgres://abaxus:secret@localhost:5432/abaxus?sslmode=disable"
security:
  master_key: ""      # Env: API_MASTER_KEY
  encryption_key: ""   # Env: ENCRYPTION_KEY — openssl rand -hex 32
events:
  max_batch_size: 1000
  dedup_window_hours: 24
  store:
    backend: postgres  # or timescaledb, clickhouse
  queue:
    backend: postgres   # or kafka
```

### Kubernetes (Helm)

The chart's `values.yaml` mirrors `internal/config/config.go`'s `Config` struct field-for-field under a top-level `config:` key, rendered into a `ConfigMap` and mounted as YAML — the same schema as `abaxus.example.yaml`, just camelCased for Helm convention:

```yaml
# values.yaml (excerpt)
replicaCount: 2

config:
  server:
    logLevel: info
    corsOrigins: "*"
  events:
    maxBatchSize: 1000
    dedupWindowHours: 24
    retentionMonths: 0        # 0 = retain forever
    store:
      backend: postgres        # postgres | timescaledb | clickhouse
    queue:
      backend: postgres         # postgres | kafka

# Secrets are deliberately kept out of `config:` — see below
secret:
  create: false
  existingSecret: abaxus-secrets   # DATABASE_URL, API_MASTER_KEY, ENCRYPTION_KEY

migrationJob:
  enabled: true   # runs one-time schema migrations to completion before the
                   # rolling update starts, via a pre-install/pre-upgrade hook
```

```bash
helm install abaxus ./charts/abaxus-api -f my-values.yaml
```

For real deployments, set `secret.create=false` and `secret.existingSecret` to a Secret you manage out-of-band (sealed-secrets, External Secrets Operator, your cloud KMS) rather than letting the chart create one from plain values. Rolling updates are safe by design: migrations are idempotent and self-applied on boot (guarded, see `docs/operations.md`), and every background worker uses `FOR UPDATE SKIP LOCKED`, so old and new pod versions can run side by side mid-rollout without double-processing.

---

## What's in the core

Metric definitions and aggregation · versioned price plans · customers · subscriptions · event ingestion (REST/CloudEvents/OTLP/Kafka, single/batch/backfill) · eventual + exact usage with a drift-verify endpoint · pricing calculation · single/bulk invoicing · Stripe, Adyen, and Worldpay payments · entitlements with multi-subscription resolution · plan/subscription versioning and amendments · webhooks with retry + DLQ · append-only hash-chained audit ledger · usage and ledger export · Prometheus metrics · OpenAPI spec.

For the architecture decisions behind these — why Postgres-only, why CloudEvents, why the audit ledger is hash-chained, how the open-core boundary is drawn — see [`ARCHITECTURE.md`](ARCHITECTURE.md).

---

## API reference

The OpenAPI spec ([`api/openapi.yaml`](api/openapi.yaml)) is the source of truth. Generated SDKs and interactive docs are built from it.

---

## Status

Actively developed. The architecture and roadmap are documented in [`ARCHITECTURE.md`](ARCHITECTURE.md), including what's already shipped versus what's tracked as an ADR-driven addition.
