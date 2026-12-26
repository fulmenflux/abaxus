<div align="center">

# ABAXUS

Usage-based metering and billing that runs where your data already lives.

[Architecture](ARCHITECTURE.md) |
[Operations](docs/operations.md) |
[API Reference](api/openapi.yaml) |
[Helm Chart](charts/abaxus-api)

[![CI Status](https://img.shields.io/github/actions/workflow/status/ABAXUS-Software/abaxus/ci.yml?style=flat-square)](https://github.com/ABAXUS-Software/abaxus/actions/workflows/ci.yml)
[![Go Report Card](https://goreportcard.com/badge/github.com/ABAXUS-Software/abaxus?style=flat-square)](https://goreportcard.com/report/github.com/ABAXUS-Software/abaxus)
![GitHub Stars](https://img.shields.io/github/stars/ABAXUS-Software/abaxus?style=flat-square)

</div>

[abaxus](https://abaxus.software/?ref=oc-main-readme) meters events, prices them, invoices them, and hands you an audit trail you can defend to a customer, an auditor, or a regulator — all from a single Go binary backed by PostgreSQL. No Kafka. No ClickHouse. No Redis. If you've evaluated OpenMeter or Lago and stalled at "now I need to run four more services," ABAXUS is built for that exact moment.

## Features

- **Usage Metering** — Ingest events over REST, [CloudEvents](https://cloudevents.io), OpenTelemetry (OTLP), or Kafka. Meter on `event_time` with explicit clock-skew tolerance and a configurable late-event policy, so out-of-order arrivals never silently corrupt a period.
- **Usage-Based Billing** — Price and invoice from metered usage, single or bulk. Tiered and graduated pricing, plus native Stripe, Adyen, and Worldpay payments.
- **Drift Verification** — `POST /v1/usage/verify` recomputes usage from raw events and reports drift against the materialized aggregate, on demand. "Why is this invoice this number" is a query, not an incident.
- **Entitlements** — Multi-subscription resolution (OR / SUM / latest) for boolean, limit, and custom feature gates.
- **Plan & Subscription Versioning** — Amend plans and subscriptions with a clean amendment trail, without rewriting billing history.
- **Audit Ledger** — Append-only and hash-chained across every plan, subscription, entitlement, invoice, and payment change.
- **Webhooks & Export** — At-least-once delivery with retry and a dead-letter queue; export usage and ledger data to warehouse-friendly sinks.
- **Outcome-Based Billing** — Meter agent runs and AI completions as first-class metric semantics, not a counter workaround.

## Data Sovereignty

ABAXUS is one binary against Postgres, so it runs co-located with your events and your customers' data — in your own Kubernetes cluster, your own VPC, your own region — with nothing required to cross a vendor boundary to compute a bill. For teams evaluating vendors under the EU **NIS2 directive**, or any regime that scrutinizes where billing data physically sits, that's a structural answer, not a compliance questionnaire.

## Getting Started

### Self-hosted

```bash
git clone https://github.com/ABAXUS-Software/abaxus.git
cd abaxus
docker compose up
```

Send your first event:

```bash
curl -X POST http://localhost:8080/v1/events \
  -H "Authorization: Bearer $API_MASTER_KEY" \
  -H "Content-Type: application/cloudevents+json" \
  -d '{
    "id": "evt_001",
    "specversion": "1.0",
    "type": "api_calls",
    "subject": "cust_123",
    "time": "2026-07-30T12:00:00Z",
    "data": { "value": 1 }
  }'
```

Query usage back:

```bash
curl "http://localhost:8080/v1/usage?customer_id=cust_123&metric_key=api_calls" \
  -H "Authorization: Bearer $API_MASTER_KEY" | jq
```

### Kubernetes

```bash
helm install abaxus ./charts/abaxus-api -f my-values.yaml
```

Migrations run to completion via a pre-install/pre-upgrade hook before the rolling update starts. Every background worker uses `FOR UPDATE SKIP LOCKED`, so old and new pod versions can run side by side mid-rollout without double-processing.

### Configuration

Every setting has a YAML key, an environment variable, and a built-in default (env always wins). Secrets — `DATABASE_URL`, `API_MASTER_KEY`, `ENCRYPTION_KEY` — should come from the environment or a secrets manager, never committed to YAML.

| Where | Reference |
|---|---|
| Binary / docker-compose | [`abaxus.example.yaml`](abaxus.example.yaml) — the annotated reference for every key |
| Helm | [`charts/abaxus-api/values.yaml`](charts/abaxus-api/values.yaml) — mirrors the same schema under `config:`, camelCased |

```bash
abaxus-api --config /etc/abaxus/abaxus.yaml
```

## Deployment Topologies

| Topology | What you run | Best for |
|---|---|---|
| Single binary | `abaxus-api` + PostgreSQL | Fastest path to production, smallest footprint |
| Docker Compose | Container + Postgres container | Local dev, staging, small production |
| Kubernetes (Helm) | Stateless replicas + HA Postgres work queue | Teams standardized on k8s, horizontal scale-out |
| Dedicated environment | ABAXUS in your own cloud account/region | Regulated or sovereignty-sensitive workloads |

Kafka ingest and an analytical `UsageReader` adapter (DuckDB/ClickHouse) are optional add-ons behind the same interfaces — never required to run the product.

## Why not just use OpenMeter or Lago?

| | OpenMeter | Lago | ABAXUS |
|---|---|---|---|
| Required runtime deps | Kafka + ClickHouse | Postgres + Redis + 5 services | Postgres only |
| Deploy unit | Multiple services | docker-compose stack | Single Go binary |
| Payments in OSS | Via Stripe app | Limited | Stripe + Adyen + Worldpay native |
| Built-in correctness self-check | No | No | `POST /v1/usage/verify` |
| Outcome / agentic billing | Counter-centric | Counter-centric | First-class outcome events |

The full reasoning behind each of these — and the open-core boundary between what's free and what's commercial — is in [ARCHITECTURE.md](ARCHITECTURE.md).

## SDKs

Generated from the published [OpenAPI spec](api/openapi.yaml) — the spec is the source of truth, not the generated code.

```bash
make sdk-gen        # Go, TypeScript, and Python clients into sdks/
```

## Architecture

Postgres-only single-binary runtime, `event_time` metering with clock-skew and late-event policy, exactly-once event counting (see [docs/ingest.md](docs/ingest.md)), hash-chained audit ledger, CloudEvents as the canonical envelope, and the open-core boundary — every decision is recorded as an ADR in [ARCHITECTURE.md](ARCHITECTURE.md).

## Development

```bash
go build ./...
go vet ./...
go test ./... -race
```

## Contributing

Contributions are welcome. Read [CONTRIBUTING.md](CONTRIBUTING.md) first: your first pull request needs a signed [Contributor License Agreement](CLA.md), which the CLA bot asks for on the pull request.

## License

[GNU Affero General Public License v3.0](LICENSE) (AGPL-3.0). You may self-host, modify, and use ABAXUS commercially, including as a hosted service. If you modify it and let users interact with it over a network, you must offer those users the source code of your modified version under the same license. See [ARCHITECTURE.md](ARCHITECTURE.md#6-open-core-boundary-what-ships-where) for the open-core split between the OSS core and the commercial control plane.

The license covers the code, not the ABAXUS name or logo. See [TRADEMARKS.md](TRADEMARKS.md).
