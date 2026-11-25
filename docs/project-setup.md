# Project setup, budgets, prepaid credit, assistants

**Edition:** open source.

## Manifest (`/v1/manifest`)

One YAML (or JSON) file with `apiVersion: abaxus/v1`, `metrics:` and `plans:`.

- `POST /v1/manifest/apply?dry_run=true` returns what each resource would do: `create`, `update`, `unchanged`, `conflict`, `invalid`. Without `dry_run` it applies, **only if nothing is invalid or in conflict**.
- Applying twice changes nothing the second time. A metric's `aggregation_type`, `value_type` and `kind` cannot change after creation (conflict). Plans are immutable: changed content publishes the next version number; an explicit `version` that exists with different content is a conflict.
- A plan may only charge for a metric that exists or is created in the same file. A charge may carry `tax_rate` (VAT percent, 0 to 100) for e-invoices; without it the seller's default rate applies.
- Applying is a series of statements, not one transaction. If it stops part-way, apply again: finished resources report `unchanged`.
- `GET /v1/manifest` exports the current project in the same format. CLI: `abaxus-cli apply -f project.yaml --dry-run`, `abaxus-cli manifest`.

Not in the manifest yet: customers, subscriptions, budgets, webhooks, connectors.

## Budgets and alerts (`/v1/budgets`)

A monthly usage limit (in the metric's unit, not money) per customer and metric, UTC calendar month. Alerts at thresholds (default 50, 80, 100 percent) fire **once per threshold per month** as the webhook event `budget.threshold_crossed`. A worker checks every 30 s, so an alert can lag by that long. `GET /v1/budgets/forecast` projects usage to month end: sum and count are extended at the pace so far (`method: linear`), the others (max, min, last, unique count, percentile) **hold** their value so far (`method: hold`). Confidence is `low` in the first tenth of the month.

`GET /v1/forecast/spend?subscription_id=` prices that projection with the subscription's own plan version and overrides, through the same charge calculation invoices use, and returns spend so far, projected month-end spend and one line per charge. The month is the UTC calendar month (the billing anchor is not applied). VAT, discounts and prepaid credit are not included.

## Prepaid credit (`/v1/wallets`) and decisions (`/v1/decisions/check`)

The balance is the sum of an append-only ledger. Grants and debits take an optional `reference` that makes them idempotent. Debits are serialised per customer: 30 concurrent debits against 100 of credit succeed exactly ten times. A wallet holds one currency.

`POST /v1/decisions/check` answers allow or deny from hard budget caps and from the wallet balance, for gateways that ask before doing billable work.

**Enforcing caps at ingest (off by default).** With `events.enforce_hard_caps: true` (`ENFORCE_HARD_CAPS`), ingest refuses an event that would take a customer past a hard cap: HTTP 429 `BUDGET_CAP_REACHED` (per item `429` in a batch); refused events are not stored. A retry of an event accepted earlier is still answered "duplicate". Only `sum` and `count` metrics are enforced. Usage is read from a per-replica cache (2 s) that this replica advances as it accepts events, so with N replicas a cap can be overshot by what the others accept within that time. A database error while checking lets the event through.

**Prepaid credit pays invoices.** When an invoice is charged, the customer's credit in the invoice's currency is used first, up to the invoice total (never converted between currencies). If credit covers it all, no card is charged (`provider: prepaid_credit`). If the card then fails, the credit is returned and the invoice stays open; a retry draws it again. The debit is idempotent per invoice and attempt, so concurrent or repeated charges take the credit once. `invoices.credit_applied` and the e-invoice's prepaid amount show it.

## Assistants (`/v1/mcp`)

MCP over HTTP (JSON-RPC, no streaming). Tools: `export_manifest`, `apply_manifest`, `ingest_event`, `ingestion_status`, `set_budget`, `get_forecast`, `get_spend_forecast`, `check_decision`, `list_invoice_formats`. It needs an API key. A **secret** key can change anything in the project. A **read-only** key (`key_type: read`, prefix `mbp_ro_`) can call every GET endpoint, plus the questions that change nothing (decisions, pricing calculate and preview, usage compute and verify): any other write is refused with 403 `READ_ONLY_KEY`. Through MCP a read-only key does not see the tools that change data and cannot call them. Create a separate key for each assistant so it can be deleted later.
