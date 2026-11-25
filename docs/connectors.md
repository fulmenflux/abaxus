# Connectors: OpenTelemetry, JSON lines, SQL

**Edition:** open source. All connectors end in the same ingest path as `POST /v1/events`, so the same identity `(project, source, id)`, late-event rules and conflict handling apply. See [ingest.md](ingest.md).

## JSON lines (Fluent Bit, Fluentd, files)

`POST /v1/events/lines?id=…&subject=…&type_name=…` with one JSON record per line or a JSON array. The query string says which field is which: `id`, `subject` (customer), `type` (field) or `type_name` (constant), `value` (empty means 1), `time`, `source`, `subscription`, `properties=a,b`. Dotted paths work (`account.id`).

- `id` must be a stable field. `id=hash` derives it from the whole record: identical records then count once.
- The answer counts accepted, duplicate, quarantined, conflicts and rejected, and lists the first 20 errors by record number. Unmappable records are reported, never dropped silently.
- Set `subscription` when the usage belongs on a subscription's invoice. The invoice calculation only counts events that carry the subscription's id.

## OpenTelemetry

`POST /v1/otlp/v1/metrics`, OTLP/HTTP with **JSON** encoding (protobuf is refused with 415). Collector: `otlphttp` exporter, `encoding: json`, `compression: none`, and the `cumulativetodelta` processor.

- Delta sums and gauges become one event per data point. **Cumulative sums are refused**: counting a running total would count the same usage again on every export.
- Histograms and summaries are skipped and listed.
- Customer: attribute `customer_id` on the point or its resource (`?customer_attribute=` changes the name). Subscription: attribute `subscription_id`.
- The event id is a hash of the metric, attributes, resource attributes and time, so a retried export counts once and two pods reporting at the same instant stay two events.

## SQL query (PostgreSQL only)

`POST /v1/connectors/sql` saves a query, a cursor column and a mapping. A poller runs it every `interval_seconds` (minimum 5).

- The connection string is stored AES-GCM encrypted and never returned. The query runs in a **read-only transaction** with a 30 s timeout. Creating a source runs it once to prove it works.
- It reads `WHERE cursor >= position`. The row at the position is read again on purpose; its event id is the row id, so it is a duplicate, not a second count. The position moves only after the batch went through ingest.
- Rows that cannot be mapped are skipped and shown in `last_error`.
- **Limits:** the cursor column must increase and never be NULL. If more than `batch_size` rows share one cursor value the source stops with an error. The server connects to the host in the connection string, so only trusted operators should hold a secret key. Only PostgreSQL.

## Not built

OTLP over protobuf, OTLP logs and traces, MySQL and other SQL databases, file-drop watching.
