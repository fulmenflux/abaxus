# Connectors: OpenTelemetry, JSON lines, SQL

**Edition:** open source. All connectors end in the same ingest path as `POST /v1/events`, so the same identity `(project, source, id)`, late-event rules and conflict handling apply. See [ingest.md](ingest.md).

## JSON lines (Fluent Bit, Fluentd, files)

`POST /v1/events/lines?id=…&subject=…&type_name=…` with one JSON record per line or a JSON array. The query string says which field is which: `id`, `subject` (customer), `type` (field) or `type_name` (constant), `value` (empty means 1), `time`, `source`, `subscription`, `properties=a,b`. Dotted paths work (`account.id`).

- `id` must be a stable field. `id=hash` derives it from the whole record: identical records then count once.
- The answer counts accepted, duplicate, quarantined, conflicts and rejected, and lists the first 20 errors by record number. Unmappable records are reported, never dropped silently.
- Set `subscription` when the usage belongs on a subscription's invoice. The invoice calculation only counts events that carry the subscription's id.

## OpenTelemetry

`POST /v1/otlp/v1/metrics`, OTLP/HTTP with **protobuf** (`application/x-protobuf`, the collector default) or JSON. Gzip is accepted. Collector: the `otlphttp` exporter with `endpoint: <base>/v1/otlp` and the `cumulativetodelta` processor. A protobuf export is answered with an `ExportMetricsServiceResponse` (rejected points in `partial_success`).

- Delta sums and gauges become one event per data point. **Cumulative sums are refused**: counting a running total would count the same usage again on every export.
- Histograms and summaries are skipped and listed.
- Customer: attribute `customer_id` on the point or its resource (`?customer_attribute=` changes the name). Subscription: attribute `subscription_id`.
- The event id is a hash of the metric, attributes, resource attributes and time, so a retried export counts once and two pods reporting at the same instant stay two events.

## SQL query (PostgreSQL and MySQL)

`POST /v1/connectors/sql` saves a query, a cursor column and a mapping. A poller runs it every `interval_seconds` (minimum 5).

- Connection strings are `postgres://…` or `mysql://user:pass@host:3306/db`. The string is stored AES-GCM encrypted and never returned. The query runs in a **read-only transaction** with a 30 s timeout (PostgreSQL `statement_timeout`, MySQL `MAX_EXECUTION_TIME`). Creating a source runs it once to prove it works.
- It reads `WHERE cursor >= position`. The row at the position is read again on purpose; its event id is the row id, so it is a duplicate, not a second count. The position moves only after the batch went through ingest.
- Rows that cannot be mapped are skipped and shown in `last_error`.
- **Limits:** the cursor column must increase and never be NULL. If more than `batch_size` rows share one cursor value the source stops with an error. The server connects to the host in the connection string, so only trusted operators should hold a secret key. Other databases are not supported. MySQL rows reach the mapping as JSON: `DECIMAL` and integer columns stay numbers, dates become RFC 3339 (UTC).

## File drop

`POST /v1/connectors/files` watches a sub-folder of `events.file_drop_root` (`FILE_DROP_ROOT`; empty turns the feature off) for `.ndjson`, `.jsonl` and `.json` (array) files, every `interval_seconds` (default 10).

- `folder` is one plain name (letters, digits, `-`, `_`), never a path, and is unique across projects. A source cannot reach outside the root.
- A file changed in the last 2 seconds is left alone, since it may still be written. A file that was read moves to `processed/`. A file that cannot be read or parsed, or whose ingest failed, moves to `failed/` with `<name>.error.txt` beside it. Records that cannot be mapped are skipped and listed in `last_error` (a note about skipped records stays until the next non-empty run).
- Dropping the same file twice counts nothing twice (record ids). Files over 64 MB are refused.
- The mapping is the same as for JSON lines, including `subscription`.

## Not built

OTLP logs and traces; databases other than PostgreSQL and MySQL as SQL sources; watching remote storage (S3, SFTP) for files.
