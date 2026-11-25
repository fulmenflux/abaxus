# Project setup, budgets, prepaid credit, assistants

**Edition:** open source.

## Manifest (`/v1/manifest`)

One YAML (or JSON) file with `apiVersion: abaxus/v1`, `metrics:` and `plans:`.

- `POST /v1/manifest/apply?dry_run=true` returns what each resource would do: `create`, `update`, `unchanged`, `conflict`, `invalid`. Without `dry_run` it applies, **only if nothing is invalid or in conflict**.
- Applying twice changes nothing the second time. A metric's `aggregation_type`, `value_type` and `kind` cannot change after creation (conflict). Plans are immutable: changed content publishes the next version number; an explicit `version` that exists with different content is a conflict.
- A plan may only charge for a metric that exists or is created in the same file.
- Applying is a series of statements, not one transaction. If it stops part-way, apply again: finished resources report `unchanged`.
- `GET /v1/manifest` exports the current project in the same format. CLI: `abaxus-cli apply -f project.yaml --dry-run`, `abaxus-cli manifest`.

Not in the manifest yet: customers, subscriptions, budgets, webhooks, connectors.

## Budgets and alerts (`/v1/budgets`)

A monthly usage limit (in the metric's unit, not money) per customer and metric, UTC calendar month. Alerts at thresholds (default 50, 80, 100 percent) fire **once per threshold per month** as the webhook event `budget.threshold_crossed`. A worker checks every 30 s, so an alert can lag by that long. `GET /v1/budgets/forecast` extends the pace so far to month end (linear; sum and count metrics only; confidence is `low` in the first tenth of the month). Forecast is usage, not spend.

## Prepaid credit (`/v1/wallets`) and decisions (`/v1/decisions/check`)

The balance is the sum of an append-only ledger. Grants and debits take an optional `reference` that makes them idempotent. Debits are serialised per customer: 30 concurrent debits against 100 of credit succeed exactly ten times. A wallet holds one currency.

`POST /v1/decisions/check` answers allow or deny from hard budget caps and from the wallet balance. **It is advisory**: the server does not block ingest on it; your gateway asks first. **Credit is not drawn down automatically by usage or invoices yet**; debit it with the API.

## Assistants (`/v1/mcp`)

MCP over HTTP (JSON-RPC, no streaming). Tools: `export_manifest`, `apply_manifest`, `ingest_event`, `ingestion_status`, `set_budget`, `get_forecast`, `check_decision`, `list_invoice_formats`. It needs a secret key, and a secret key can change anything in the project: create a separate key for assistants. There is no read-only key type yet.
