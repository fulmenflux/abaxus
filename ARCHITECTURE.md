# Abaxus Core — Architecture & Spec Update

*A principal-architect pass on the core README, aligned to the strategy we settled earlier: compete with the OpenMeter open core, and stand out on operational simplicity, correctness, data sovereignty, agentic-native billing, and an honest open-core boundary whose commercial layer sits **above** the metering plane.*

---

## 1. Requirements

### Functional (already in the README, kept)
Metric definitions and aggregation, versioned price plans, customers, subscriptions, event ingestion (single/batch/backfill/Kafka), eventual + exact usage, pricing calculation, single/bulk invoicing, Stripe/Adyen payments, entitlements with multi-subscription resolution, plan/subscription versioning and amendments.

### Functional (added by this update)
CloudEvents-compatible ingestion, OpenTelemetry ingestion source, a built-in usage **verify/drift** check, an append-only **audit ledger**, **webhooks/notifications**, **usage export** sinks, an **MCP** interface, and generated SDKs from a published OpenAPI spec.

### Non-functional drivers (the reason the architecture looks the way it does)
These are the quality attributes we are optimising for, in priority order. Every ADR traces back to one of them.

| # | Driver | Target | Why it wins against OpenMeter |
|---|--------|--------|-------------------------------|
| D1 | **Operational simplicity** | One static Go binary, Postgres the only required dependency. `docker run` to a working billing engine. | OpenMeter requires Kafka + ClickHouse; Lago requires Postgres + Redis + 5 services. A platform team that must run this in production feels this difference immediately. |
| D2 | **Correctness & explainability** | Every number on an invoice traces to raw events; idempotency, ordering, clock-skew, and late-event handling are first-class and visible. | Neither competitor exposes a self-check. "Show me why this invoice is this number" is answerable here. |
| D3 | **Data sovereignty** | Runs co-located with events and agent runtimes; nothing crosses a vendor boundary. | Structural, and the basis of the EU/regulated wedge. |
| D4 | **Agentic / outcome-native billing** | Outcome events (resolved tickets, agent actions, completions) are first-class, not a counter workaround. | OpenMeter and Lago are counter-centric; they have no concept of a structured completion payload. |
| D5 | **Interoperability at the edges** | CloudEvents, OTLP, OpenAPI-first SDKs, webhooks, MCP. | Cheap integration is the whole game for a layer that must fit into what teams already run. |
| D6 | **Honest open-core boundary** | The OSS core is genuinely complete through invoicing and payments. The commercial layer sells assurance and finance value, not SSO/RBAC/UI gating. | Buyers resent paying for commodity. Both competitors gate commodity; we don't. |

### Constraints
Solo maintainer (bias hard toward fewer moving parts). Must not require the operator to run a streaming platform or a columnar store to get started. Must remain a credible OSS project on its own, independent of the commercial layer.

---

## 2. Competitive architecture, at a glance

| Dimension | OpenMeter core | Lago | **Abaxus core (target)** |
|---|---|---|---|
| Required runtime deps | Kafka + ClickHouse | Postgres + Redis + 5 services | **Postgres only** |
| Deploy unit | Multiple services | docker-compose stack | **Single Go binary** |
| Metering store | ClickHouse (columnar stream) | Postgres + workers | Postgres append-only `events` + materialised `usage_aggregates` |
| Scale strategy | Horizontal streaming | Vertical-ish | Partitioning + rollups; **optional** analytical adapter |
| Invoicing in OSS | Partial | Yes | **Yes** |
| Payments in OSS | Via Stripe app | Limited | **Stripe + Adyen native** |
| Outcome / agentic billing | Counter-centric | Counter-centric | **First-class outcome events** |
| Built-in correctness self-check | No | No | **Yes (point-in-time drift verify)** |
| Enterprise monetisation | Cloud gates SSO/RBAC/UI | AGPL + feature gate | **Commercial = assurance & finance layer (cross-platform)** |

The single most important row is the first one. Everything else is supporting fire for "runs anywhere Postgres runs, as one binary."

---

## 3. Target architecture

```mermaid
graph TD
    subgraph Sources["Ingestion sources"]
        REST["REST /v1/events"]
        CE["CloudEvents endpoint"]
        OTLP["OpenTelemetry (OTLP)"]
        KAFKA["Kafka subscriber (optional)"]
        AGENTS["Agent framework adapters<br/>(LangChain, CrewAI, vLLM...)"]
    end

    subgraph Core["abaxus-core — single Go binary"]
        ING["Ingestion + validation<br/>idempotency · time model · late-event policy"]
        QUEUE["Postgres work queue<br/>(jobs table · LISTEN/NOTIFY · SKIP LOCKED)"]
        AGG["Aggregation worker<br/>→ usage_aggregates"]
        RATE["Pricing / rating engine"]
        INV["Invoicing + payments<br/>(Stripe · Adyen)"]
        ENT["Entitlements resolver"]
        VERIFY["Verify / drift check"]
        AUDIT["Append-only audit ledger<br/>(hash-chained)"]
        HOOK["Webhooks / notifications"]
        EXPORT["Usage & ledger export"]
    end

    PG[("PostgreSQL<br/>events · aggregates · plans · invoices · ledger")]
    OBS["/healthz · /readyz · /metrics (Prometheus)"]

    subgraph Optional["Optional, never required"]
        ANALYTIC["Analytical backend adapter<br/>(DuckDB / ClickHouse)"]
        MCP["MCP server"]
    end

    REST --> ING
    CE --> ING
    OTLP --> ING
    KAFKA --> ING
    AGENTS --> ING
    ING --> QUEUE --> AGG --> PG
    RATE --> PG
    INV --> PG
    ENT --> PG
    VERIFY --> PG
    AUDIT --> PG
    AGG -.->|large tenants| ANALYTIC
    EXPORT --> PG
    Core --- OBS

    subgraph Commercial["Commercial control plane (separate product, cross-platform)"]
        LEDGERIF["Usage Ledger Interface"]
        RECON["Continuous reconciliation +<br/>$-quantified leakage detection"]
        REVREC["Revenue recognition (ASC 606)"]
        GOV["Cost governance / budgets / caps"]
        FED["Multi-region federation"]
    end

    EXPORT --> LEDGERIF
    AUDIT --> LEDGERIF
    LEDGERIF --> RECON
    LEDGERIF --> REVREC
    LEDGERIF --> GOV
    LEDGERIF -.->|adapters| OTHERS["OpenMeter / Lago / home-grown"]
```

Read the diagram as three rings. The **core** is one binary against Postgres. The **optional** ring (analytical backend, MCP) is available but never on the critical path. The **commercial** ring consumes a normalised Usage Ledger Interface, which the core implements natively and adapters provide for other engines — that dashed line to "OpenMeter / Lago / home-grown" is what keeps the commercial layer cross-platform, which the earlier opportunity analysis identified as its core differentiator.

---

## 4. Architecture Decision Records

### ADR-001 — Postgres-only, single-binary runtime
**Status:** Accepted
**Context:** Operational simplicity (D1) is the primary differentiator. Competitors mandate streaming and/or columnar infrastructure.
**Decision:** The core requires **only PostgreSQL**. All asynchronous work (aggregation, amendment application, invoice runs, webhook delivery) runs on a Postgres-backed queue inside the same binary. No Kafka, ClickHouse, or Redis is required to run the product.
**Alternatives considered:** Kafka + ClickHouse (OpenMeter's path) — best raw ingestion scale, unacceptable operator burden for the target buyer. Postgres + Redis (Lago's path) — one more moving part for queueing/caching we can serve from Postgres.
**Consequences:** (+) trivially deployable, one thing to back up, one thing to secure, matches the sovereignty story. (−) a hard scale ceiling on a single Postgres instance.
**Trade-off:** We accept a scale ceiling in exchange for the operational story that wins the deal, and we mitigate the ceiling with ADR-008 rather than by adding required infrastructure.

### ADR-002 — event_time metering with explicit clock-skew and late-event policy
**Status:** Accepted
**Context:** Correctness (D2). The README already surfaces `late_event_count`; make the whole time model explicit and configurable.
**Decision:** Meter on `event_time`, not `ingest_time`. Record both. Introduce a per-org/per-metric **clock-skew tolerance** and a first-class **late-event policy** (`accept_into_open_period` | `route_to_next_period` | `reject` | `quarantine`). Out-of-order arrival within a period must not change the aggregate.
**Alternatives:** ingest_time metering (simpler, silently wrong across skew and batching). Streaming watermarks (Flink-style, reintroduces the infrastructure we removed in ADR-001).
**Consequences:** (+) skew and lateness become documented, testable behaviour instead of silent leakage; feeds the verify check (ADR-009) and the conformance suite. (−) more configuration surface; must be defaulted sanely.
**Trade-off:** A little complexity at the edge buys the correctness claim that is the brand.

### ADR-003 — Idempotency via a Postgres key claimed in the storing transaction
**Status:** Accepted, amended 2026-11-24. The first implementation did not match this ADR: the key was purged after 24 hours, the check and the write were separate steps, and the server-assigned ingest channel was part of the identity, so a retry through another endpoint or a concurrent duplicate could be counted twice. The amended mechanism is in [docs/ingest.md](docs/ingest.md): identity is `(project, source, id)`, the key is claimed in the same transaction as the event and its aggregate, and keys are kept for a configurable horizon (default 400 days) with older events quarantined.
**Context:** A stable per-event identifier is mandatory. Memory-bounded dedup windows (the common streaming approach) silently double-bill on late retries after the window closes.
**Decision:** Enforce dedup with a unique index on `(tenant_id, source, id)` — `tenant_id` from the API-key auth context (never part of the event body, exactly as today), `source` the ingest channel, `id` the CloudEvents `id` (unchanged in value from the pre-migration `idempotency_key`: callers generate the same string, just place it in `id`). Dedup is **unbounded within the retention horizon**, not a short in-memory window.
**Alternatives:** Bloom filter / windowed dedup (cheap memory, wrong on late duplicates — a real revenue bug). Bolting the old `idempotency_key` on as a separate CloudEvents extension attribute alongside an independently-invented `id`/`source` (rejected — two divergent identity concepts with no guarantee they agree; see ADR-005).
**Consequences:** (+) a whole class of double-billing simply cannot happen; a strong, demonstrable correctness point. (+) folding `idempotency_key` directly into `id` means existing callers migrate by renaming one field, not learning a new concept. (−) the index grows with events.
**Trade-off:** Storage growth (mitigated by partitioning + retention aligned to the billing/audit horizon) in exchange for correctness that memory-bounded systems cannot match.

### ADR-004 — Append-only, hash-chained audit ledger as a core primitive
**Status:** Accepted
**Context:** Sovereignty + explainability (D2, D3), and the substrate the commercial finance layer needs.
**Decision:** Generalise the existing invoice audit events into a first-class **append-only ledger** spanning plan/subscription/entitlement/invoice/payment changes, each entry hash-chained to the previous for tamper-evidence. Read + export in the core.
**Alternatives:** Per-entity audit columns (what exists; not tamper-evident, hard to export). Full event-sourcing of all state (over-engineering for the core).
**Consequences:** (+) "prove how this number was produced" becomes a query; regulated buyers value this highly; clean seam for the commercial layer. (−) additional writes per mutation.
**Trade-off:** Core stays tamper-**evident**; external anchoring, RBAC-scoped audit exports, and retention attestation are commercial.

### ADR-005 — CloudEvents as the canonical event envelope
**Status:** Accepted
**Context:** Interoperability (D5). Accepting CloudEvents merely as one more input format mapped onto a proprietary `EventInput` understates the standards commitment and doesn't match the claim we're making against OpenMeter, whose native event shape *is* CloudEvents. Matching that claim honestly means moving the canonical envelope, not adding an adapter in front of it.
**Decision:** Replace `EventInput`/`domain.Event` with the CloudEvents envelope as the canonical internal event structure, and publish `application/cloudevents+json` as the ingestion content-type across REST, batch, backfill, and Kafka. Field mapping:

| Current field | CloudEvents field | Notes |
|---|---|---|
| `idempotency_key` | `id` | Verbatim — callers keep generating the same string, just place it in `id` |
| *(API-key auth context)* | *(out-of-band)* | Tenant scoping is never a CloudEvents attribute; enforced the same way it is today |
| — | `source` | Producer-supplied, default `default` (amended 2026-11-24). It is part of the idempotency identity, so it must NOT be derived from the endpoint: the same event sent through REST, batch, backfill or Kafka is one event |
| `metric_key` | `type` | e.g. `com.abaxus.metric.api_calls` |
| `customer_id` | `subject` | CloudEvents' reserved "subject of the event" slot — enables filtering/routing without decoding `data` |
| `timestamp` (event_time, ADR-002) | `time` | Unchanged semantics |
| `subscription_id`, `value`, `properties` | `data` | Everything billing-specific |

OTLP is deliberately **not** part of this ADR — it is a metrics data model, not a CloudEvents-compatible shape, and bundling it here would overstate how close the two lifts are; it gets its own ADR if pursued.
**Alternatives considered:** Keep `EventInput` canonical and accept CloudEvents only as a mapped alternate format (smaller blast radius, but still "our format, plus an adapter" rather than a genuine standards claim). Bolt the existing `idempotency_key` onto the envelope as a custom extension attribute alongside an independently-invented `id`/`source` (rejected — creates two identity concepts, CloudEvents' native `(source, id)` dedup contract and a business-level extension, with no guarantee they agree).
**Consequences:** (+) genuine standards-native ingestion, matching the competitive claim against OpenMeter. (+) `id`/`source` fold directly into the existing dedup guarantee (ADR-003) with no new concept for callers; `subject` gives customer-level routing for free. (−) breaking change to the wire format for any existing integration against `EventInput` — touches every `EventStore` backend (Postgres/TimescaleDB/ClickHouse), the `events` table schema, and all ingestion paths. (−) must track CloudEvents spec drift.
**Trade-off:** A one-time breaking migration and a wider blast radius than a bolted-on adapter, in exchange for an honest, spec-conformant ingestion story instead of a proprietary format with CloudEvents support layered on top.

### ADR-006 — Outcome / agentic events as first-class metric semantics
**Status:** Accepted
**Context:** D4, and a genuine gap in both competitors.
**Decision:** Keep outcome events on the same ingestion pipeline (as the README does) but treat the completion payload as first-class: a metric `kind` of `counter` vs `outcome`, with `properties` (outcome_type, agent_run_id, model) validated and queryable. Ship adapters for agent frameworks that emit completion events co-located with inference.
**Alternatives:** Model outcomes as generic counters (works mechanically, loses the queryable structure and the marketing wedge).
**Consequences:** (+) a positioning line neither competitor can copy without re-architecting; token/completion data never leaves the customer's environment. (−) a second metric shape to reason about in aggregation and rating.
**Trade-off:** Modest extra modelling for a category-defining differentiator.

### ADR-007 — Open-core boundary via a Usage Ledger Interface
**Status:** Accepted
**Context:** D6, and the earlier decision that the commercial layer must be **cross-platform** (works atop OpenMeter/Lago/home-grown), not welded to our core.
**Decision:** Define a normalised **Usage Ledger Interface** (usage aggregates + raw event access + audit ledger + export). The core implements it natively; adapters implement it for other engines. The commercial control plane consumes only this interface.
**Alternatives:** Commercial features coupled to Abaxus core internals (simpler short-term; destroys the cross-platform market and ties revenue to core adoption that is currently zero).
**Consequences:** (+) commercial layer addresses every metering user, not just ours; core adoption and commercial revenue are decoupled bets. (−) an interface to design and hold stable.
**Trade-off:** Interface discipline now in exchange for a far larger commercial market and a cleaner OSS story.

### ADR-008 — Pluggable UsageReader with an optional analytical backend
**Status:** Accepted
**Context:** ADR-001's scale ceiling needs an honest answer that does not reintroduce required infrastructure.
**Decision:** Put reads behind a `UsageReader` interface. Default implementation is Postgres (partitioned `events` + materialised `usage_aggregates`). Provide an **optional** analytical adapter (DuckDB embedded, or ClickHouse for the largest tenants) selectable by config, behind the same interface. Never required.
**Alternatives:** Force ClickHouse for everyone (loses D1). Ignore the ceiling (dishonest, breaks at scale).
**Consequences:** (+) small and mid tenants run pure Postgres; large tenants opt into analytics without changing APIs. (−) two read paths to test; the conformance suite must cover both.
**Trade-off:** Some internal complexity to preserve the "simple by default, scalable when needed" promise.

### ADR-009 — Built-in point-in-time verify/drift; continuous reconciliation is commercial
**Status:** Accepted
**Context:** Correctness (D2) as a visible core feature, without giving away the commercial product.
**Decision:** The core exposes `POST /v1/usage/verify` — recompute from raw `events` and report drift against materialised `usage_aggregates`, single-instance, point-in-time. Continuous, cross-platform, dollar-quantified reconciliation with an approved correction workflow is the commercial product (opportunity #1).
**Alternatives:** No self-check (competitor parity, misses the wedge). Full reconciliation in OSS (cannibalises the commercial layer).
**Consequences:** (+) the core can prove its own correctness, which is unique and demo-able; a natural upsell to continuous monitoring. (−) must draw and hold the free-vs-paid line clearly.
**Trade-off:** Give away the point-in-time check to earn trust; charge for the always-on, cross-engine, finance-grade version.

---

## 5. Concrete README changes

Section numbers refer to the existing README. **Keep** unless noted.

**Front matter — add two short sections.**
- *Design principles:* the six drivers from §1 above, one line each. Lead with "one binary, Postgres only."
- *Architecture & deployment:* the dependency comparison table from §2, plus deploy targets (single binary, Docker, Helm) and the explicit statement that Kafka, ClickHouse, and Redis are optional and never required.

**§5 Event Ingestion — expand the contract.**
- Migrate the canonical event envelope to **CloudEvents** (`application/cloudevents+json`) per ADR-005's field mapping — this replaces `EventInput`, it is not an adapter in front of it. Document the mapping table (`id`←idempotency key, `source`←ingest channel, `subject`←`customer_id`, `type`←`metric_key`, `time`←`event_time`, `data`←the rest) directly in this section so integrators see it without reading the ADR.
- Add an **OTLP** ingestion source alongside REST and Kafka, as a separate, later lift — do not present it as part of the CloudEvents migration (different data model, see ADR-005).
- Add an explicit **Time model** subsection: `event_time` (CloudEvents `time`) meters, `ingest_time` recorded, clock-skew tolerance config, out-of-order guarantee.
- Promote **late-event policy** to a configurable field (`accept_into_open_period | route_to_next_period | reject | quarantine`) and document the period-adjustment path when a closed period is reopened.
- Document the **dedup horizon** explicitly (amended 2026-11-24: kept for `idempotency_horizon_days`, default 400; events older than the horizon are quarantined; identity is `(project, source, id)`) — state it exactly, see docs/ingest.md.
- Add `metric.kind` (`counter | outcome`) per ADR-006 and note the validated `properties` for outcome events.
- Call out the **breaking-change/migration window** for existing `EventInput` integrations explicitly — this is a real cost of ADR-005 and should not be silently absorbed into a version bump.

**§6 Usage — add the self-check.**
- Add `POST /v1/usage/verify` (drift between exact recompute and materialised aggregates; returns per-metric drift and a total). Note it is point-in-time and single-instance; continuous/cross-platform is commercial.
- State the eventual-consistency **lag SLO** target next to `meta.lag_seconds`.

**New §11 — Audit ledger.**
- `GET /v1/audit` (filter by entity/type/time), `GET /v1/audit/export`, and per-entity trails. Append-only, hash-chained. Note tamper-evidence in core; external anchoring + RBAC-scoped compliance exports are commercial.

**New §12 — Webhooks & notifications.**
- Subscribe to usage-threshold, entitlement-exceeded, and invoice-lifecycle events. At-least-once delivery with retries and a DLQ (same Postgres-queue machinery, no new dependency).

**New §13 — Usage & ledger export.**
- Export usage aggregates and audit ledger to warehouse-friendly sinks (S3/Parquet, Postgres COPY, webhook). This is also the concrete surface of the Usage Ledger Interface (ADR-007).

**New §14 — Interfaces & SDKs.**
- Published **OpenAPI** spec is the source of truth; Go/TS/Python SDKs are generated. Optional **MCP** server for natural-language usage/billing queries.

**New §15 — Operations.**
- `/healthz`, `/readyz`, Prometheus `/metrics`, structured logs. Partitioning strategy for `events` (monthly), retention and rollup config, backup guidance. Because "operationally simple" is the pitch, the ops surface must be first-class and documented.

**Keep as-is (already strong, competitive advantages):** §9 Entitlements (multi-subscription OR/SUM/latest resolution is genuinely good), §10 plan/subscription versioning and amendments, §7 pricing calculate/preview, §8 invoicing single/bulk, Payments (Stripe + Adyen native in OSS is ahead of OpenMeter).

---

## 6. Open-core boundary (what ships where)

**OSS core (licensed [AGPL-3.0](LICENSE) — open source, free to self-host, modify and host; anyone who offers a modified version over a network must publish their changes under AGPL-3.0):**
metrics, versioned plans, customers, subscriptions, ingestion (REST/CloudEvents/OTLP/Kafka), eventual + exact usage, **verify/drift**, pricing, invoicing (single/bulk), **payments (Stripe/Adyen/Worldpay)**, entitlements, versioning/amendments, webhooks, **append-only hash-chained audit**, usage export, Prometheus, single binary + Helm.

**Commercial control plane (separate product, cross-platform via the Usage Ledger Interface):**
continuous reconciliation + dollar-quantified leakage detection + approved correction workflow (opportunity #1), revenue recognition / ASC 606 (#6), cost governance / budgets / caps / forecasting, multi-region federation and consolidation, tamper-evident audit with external anchoring + RBAC/SSO + compliance exports, customer-facing usage transparency / predictive bill-shock (#3), AI cost attribution (#2).

The line to hold: the core is complete enough to run a real usage-billing business unaided (that earns adoption and trust), and the commercial layer sells **assurance and finance value** that a CFO or auditor signs off on — not commodity access gating. That is the deliberate inversion of how OpenMeter and Lago monetise.

---

## 7. Risks & mitigations

| Risk | Likelihood | Impact | Mitigation |
|---|---|---|---|
| Postgres scale ceiling hit by a large tenant | Medium | High | Partitioning + rollups by default; optional analytical adapter behind `UsageReader` (ADR-008); publish honest throughput guidance. |
| "Third free core nobody needs" — low OSS adoption | Medium | High | Differentiate on operational simplicity + correctness + agentic-native, not on being another metering engine; lead with the single-binary + verify demo. |
| Two products, one maintainer | High | High | Keep the OSS/commercial boundary crisp (ADR-007); the commercial layer reuses core primitives (audit, export) rather than forking. |
| Competitor copies the correctness angle | Low | Medium | The neutral conformance suite + verify endpoint make *you* the definition of correctness; hard to reframe once established. |
| Open-core cannibalisation (core too complete) | Medium | Medium | Point-in-time verify is free; continuous, cross-platform, dollar-quantified reconciliation is paid (ADR-009). |
| CloudEvents/OTLP/spec drift maintenance | Low | Low | Generate SDKs from OpenAPI; pin standard versions; adapters isolate change. |
| Agentic billing is early and volatile | Medium | Medium | Keep outcome events on the same pipeline; treat framework adapters as thin and replaceable. |

---

## 8. Deployment topologies

1. **Default (most users):** one `abaxus-core` binary + PostgreSQL. Nothing else.
2. **HA:** N stateless core replicas + Postgres (primary/replica). The Postgres work queue uses `FOR UPDATE SKIP LOCKED` (already used for amendments) so replicas never double-process.
3. **High-volume ingest:** enable the optional Kafka subscriber for the ingest fan-in; core internals unchanged.
4. **Very large tenant:** enable the optional analytical `UsageReader` (DuckDB/ClickHouse). APIs and semantics unchanged.
5. **With assurance:** core + commercial control plane consuming the Usage Ledger Interface, optionally alongside other engines via adapters.

Topology 1 is the one that wins deals. Everything above it is an opt-in, not a prerequisite. That ordering — simple by default, scalable on demand — is the architecture expressing the strategy.