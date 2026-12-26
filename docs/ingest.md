# Event ingestion and idempotency

Component page. Covers the REST, batch, backfill and Kafka-subscriber ingest paths, the idempotency layer, and the queue worker.

**Edition:** open source (this repository).

## 1. What it does

It accepts usage events, decides whether each is new, and makes sure every new event is stored once and counted once in `usage_aggregates`, whatever fails, is retried, or races.

It does not guarantee that a producer sends every event (see "Lost events"), and it does not make an event with the same id but different content overwrite the original.

## 2. How it works

### Event identity

An event is identified by **(project, source, id)**, the CloudEvents `source` and `id`.

- `source` is optional. When a producer omits it the server uses `default`. It is never derived from the endpoint, so the same event sent through `POST /v1/events`, `POST /v1/events/batch`, `POST /v1/events/backfill` or the Kafka subscriber is **one** event.
- `id` must be stable across retries of the same event.
- `time` is **not** part of the identity. A retry may carry a different timestamp (or none, in which case the server stamps the time of receipt) and is still a duplicate.

### Content fingerprint

Each event carries a `payload_hash` over its `type`, `subject`, `subscription_id`, `value` and `properties` (property key order and decimal formatting do not matter; `time` is excluded). It is stored with the key.

| Same identity, same fingerprint | duplicate: counted once, answer `idempotent: true` |
|---|---|
| **Same identity, different fingerprint** | **conflict**: the original is kept, HTTP 409 `IDEMPOTENCY_CONFLICT` (batch item status 409), the rejected payload is stored in `ingest_anomalies` |

### The write

All new events pass through `eventstore.WriteBatch`, which in **one transaction**:

1. claims the keys with `INSERT ... ON CONFLICT (project_id, key_hash) DO NOTHING`. The primary key of `idempotency_keys` is the single arbiter of "is this event new?";
2. inserts the events that won their key;
3. folds them into `usage_aggregates` with one grouped upsert (backfill invalidates the affected aggregates instead);
4. commits.

The key, the event and the aggregate commit together or not at all. A crash, a rollback or a deadlock cannot leave an event stored but uncounted, nor a key without its event. Rows that take locks are written in a fixed order so concurrent writers wait in line instead of deadlocking.

### Two ingest modes

| Mode | When | Acknowledgement | Duplicate / conflict answer |
|---|---|---|---|
| **direct** | `auto` and the store and queue share Postgres (default) | after the events are stored **and counted** | definitive, from the transaction |
| **queued** | Kafka queue transport, or `ingest_mode: queued` | after the events are durably queued | a known duplicate is answered at once (advisory lookup); a concurrent one is decided by the worker |

In direct mode concurrent single-event requests are **group-committed**: while one transaction runs, new requests queue up and go out together in the next. An idle system adds no latency; a busy one spreads the cost of a commit over every waiting request.

In queued mode the worker claims a batch with `FOR UPDATE SKIP LOCKED`, stores and counts it with the same `WriteBatch`, and deletes the queue rows **in the same transaction**. A failing batch is retried one message at a time to isolate the offender, which is retried up to `worker_max_attempts` and then parked as `dead` (visible, never silently dropped).

### Policy applied before the write

Per metric (cached for 5 seconds per replica): clock-skew tolerance, `late_event_policy` (accept, route to next period, reject, quarantine), outcome-kind validation. Additionally, events older than `idempotency_horizon_days` are always quarantined (below).

## 3. Setup

Nothing to configure for the defaults. Keys, in `abaxus.yaml` or as environment variables:

| YAML | Env | Default | Meaning |
|---|---|---|---|
| `events.ingest_mode` | `INGEST_MODE` | `auto` | `auto`, `direct`, `queued`, `log` (see [pipeline.md](pipeline.md)) |
| `events.ingest_flushers` | `INGEST_FLUSHERS` | `4` | parallel group-commit loops (direct mode) |
| `events.idempotency_horizon_days` | `IDEMPOTENCY_HORIZON_DAYS` | `400` | how long keys are kept |
| `events.worker_concurrency` | `WORKER_CONCURRENCY` | `4` | queue consumers |
| `events.worker_batch_size` | `WORKER_BATCH_SIZE` | `500` | events per worker transaction |
| `events.worker_max_attempts` | `WORKER_MAX_ATTEMPTS` | `5` | retries before a message is parked `dead` |
| `events.max_batch_size` | `MAX_BATCH_SIZE` | `1000` | events per batch request |
| `events.enforce_hard_caps` | `ENFORCE_HARD_CAPS` | `false` | refuse events past a hard-cap budget (429); see project-setup.md |
| `events.file_drop_root` | `FILE_DROP_ROOT` | empty | folder file sources may watch; see connectors.md |
| `events.dedup_window_hours` | `DEDUP_WINDOW_HOURS` | ignored | **deprecated**, replaced by the horizon |

Producers: send a stable `id` per event. Send `source` if two systems might reuse ids. `time` is optional.

## 4. Guarantees

- **Counted at most once** within the idempotency horizon, however an event is retried, raced, or sent through different endpoints. Verified by `test/ingest_guarantees_test.go` (50 concurrent copies of one event without a timestamp; the same event through single, batch and backfill; replay after the key is aged 30 days) against both modes.
- **Stored implies counted.** Verified by `TestWriteBatchIsAtomic` (rollback leaves no event, aggregate or key) and by the queued worker's single transaction.
- **No silent loss in the queue.** A message is either processed, or retried, or parked `dead` and logged at error level.
- **Conflicts are never silent.** A reused id with different content is answered 409 and recorded.

"Exactly-once" here means: at-least-once delivery from the producer, plus an idempotent write.

## 5. Limitations

Read these before relying on the guarantee.

- **The horizon is finite.** Keys are kept `idempotency_horizon_days` (default 400). Events dated older than that are quarantined, which is what keeps the guarantee after a key is purged. One case no server can detect: a producer that replays the same `id` with a **new** `time` after its key was purged, and a time inside the horizon.
- **Lost events are detected by you, not by this component.** If a producer never sends an event, nothing here can know. Source control totals and gap alerts (`knowledge/02`, M5) are not implemented yet. Use `POST /v1/usage/verify` to compare aggregates with stored events, not stored events with what producers meant to send.
- **`time` is not part of the content check.** Resending an id with a corrected timestamp but identical content is a duplicate; the corrected time is ignored. Correct a timestamp with a new event id.
- **Queued mode with Kafka is weaker.** The Kafka queue cannot join a Postgres transaction, so it uses the older per-message path: the event insert and the aggregate update are separate statements, a failure between them is possible and is logged at error level. Run `POST /v1/usage/verify` regularly in those deployments. They are not covered by the guarantees above.
- **The ClickHouse backend is a mirror.** With `backend: clickhouse`, PostgreSQL holds the keys, the events and the aggregates exactly as with `postgres`, and billing reads PostgreSQL, so every guarantee above holds. The events a batch stored are also inserted into ClickHouse as one block before the PostgreSQL transaction commits; the event list and histogram read ClickHouse. A ClickHouse failure fails the batch (it is retried), so the mirror does not silently fall behind. A replay of a batch that reached ClickHouse but not PostgreSQL is dropped by the block's deduplication token or merged by the ReplacingMergeTree, and reads use `FINAL`. One gap remains: if the PostgreSQL commit fails and the producer never resends, ClickHouse lists events that were not counted. The backend does not take event storage off PostgreSQL.
- **The policy cache is per replica.** A metric's late-event policy or clock-skew change can take up to 5 seconds to reach a replica that already cached the old one.
- **One aggregate row per customer, metric and month.** Concurrent writers to the same customer and metric serialise on that row. At 100 000 events with a single customer this still ran at about 70 000 events/s in batch mode (see `bench/README.md`), but it is the first place contention would show.
- **Backfill invalidates aggregates** for the affected periods instead of updating them, so backfilled periods are recomputed from events on read until new events arrive.
- **`event_queue` is a table.** Deleting processed rows creates dead tuples. Autovacuum normally keeps up; under sustained queued-mode load on a large backlog, tune `autovacuum` for `event_queue`.
- **Value range.** `data.value` must be below 10 000 000 000 in absolute value (DECIMAL(20,10)); larger values are rejected with a validation error rather than failing a whole commit.

## 6. Failure modes and recovery

| Failure | What happens | What you do |
|---|---|---|
| API replica crashes before commit | nothing stored; producer gets no ack | producer retries; the key makes it safe |
| Postgres fails during commit | unknown result to the producer | producer retries; a committed event answers `idempotent` |
| Deadlock between two writers | transaction rolled back, retried after a short random pause | none |
| Poison message (queued mode) | batch rolled back, retried singly, offender parked `dead` after `worker_max_attempts` | inspect `SELECT * FROM event_queue WHERE status='dead'`, fix the cause, set `status='pending', attempts=0` to retry |
| Worker killed mid-batch | its transaction rolls back; messages are pending again | none |
| Database down | requests fail with 500; workers back off | restore the database; producers retry |
| Producer reuses an id with different content | 409, original kept, row in `ingest_anomalies` | fix the producer's id generation |

## 7. Observability

- `billing_events_ingested_total{metric_key,status}` with status `accepted`, `quarantined`, `conflict`.
- `billing_events_deduped_total` counts duplicates answered.
- `billing_queue_depth` (queued mode and draining).
- Logs at **error** level: dead messages, aggregate update failures in the legacy path, undecodable payloads. Alert on these.
- `GET /v1/ingest/status`, `/v1/ingest/anomalies` and `/v1/ingest/quarantine` report counts, conflicts and quarantined events. The UI's Ingestion page reads them. Queue counts are instance-wide.
- Alert on: any `dead` message, a rising conflict count, queue depth that does not drain, 5xx on `/v1/events`.

## 8. Security and data

- Events carry a customer id (`subject`) and arbitrary `properties`. Do not put personal data in `properties`.
- `ingest_anomalies.payload` stores the rejected event verbatim; it follows the retention of the rest of the event data.
- Tenant scoping comes from the API key (`project_id`); it is never read from the event body.

## 9. Upgrade and compatibility

- The migration adds `idempotency_keys.payload_hash` and `event_time`, `event_queue.attempts` and `last_error`, and the `ingest_anomalies` table. All are additive and idempotent.
- **Behaviour change:** the event identity is now `(project, source, id)` with `source` defaulting to `default`. Before, the server used the endpoint name as `source`. Events ingested by the old version keep their stored source (`/ingest/rest` and so on); the same id sent again by the new version has source `default` and is **not** recognised as the old event. If you re-send history through an upgraded instance, de-duplicate it first.
- `DEDUP_WINDOW_HOURS` is ignored.
- A `GIN` index on `events.properties` was removed (nothing used it; it cost 12 to 20 percent of ingest). Outcome listings use a partial expression index. The `events` index set is now identical on every install: primary key, `(subject, type, event_time)` for exact usage, and the outcome index. `events` has no unique key on the event identity: `idempotency_keys` (binary 16-byte key hash, primary key `(project_id, key_hash)`) is the only arbiter of "new", and the key claim and the event insert share one transaction.
- API: `source` is a new optional field on events; 409 is a new response on `POST /v1/events`; batch items gain `conflict`. See `api/openapi.yaml`.

## 10. Performance

Measured on one machine with the stack in `bench/docker-compose.bench.yml`; see `bench/README.md` for method, numbers and caveats.
