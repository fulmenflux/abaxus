# Operations

Ops guidance for running Abaxus Core in production: backups, HA/replica
safety, and events partitioning/retention (ADR-001, ADR-008, Phase 7 of the
release checklist). "Operationally simple" is the pitch, so this surface is
documented as first-class rather than left to tribal knowledge.

## Backups

PostgreSQL is the single source of truth for everything, including raw
events with every `EventStore` backend (the ClickHouse backend keeps a
mirror of the events, which can be refilled from PostgreSQL) — back it up
like any other production database:

- **Continuous**: WAL archiving (`archive_mode=on`) to object storage, plus
  periodic base backups (`pg_basebackup` or your managed provider's
  snapshotting). This is what gives point-in-time recovery; a nightly
  `pg_dump` alone only gives you daily granularity.
- **Logical backups**: `pg_dump` is fine for disaster-recovery drills and
  migrating between environments, but is not a substitute for WAL-based PITR
  at any real transaction volume.
- **The encryption key is a backup item, not just a config value.**
  `security.encryption_key` (AES-256-GCM) is what makes payment method
  tokens and webhook signing secrets recoverable. Losing the key does not
  corrupt those rows — it makes them permanently undecryptable. Back the key
  up with the same rigor as the database itself, in a separate secret store,
  never in the same place as a database snapshot.
- **ClickHouse backend**: ClickHouse holds a mirror of the events for lists
  and histograms; PostgreSQL backups cover the data. To refill a lost or
  empty mirror, start the API once (it creates the table), then load the
  events from PostgreSQL with ClickHouse's `postgresql()` table function:

  ```sql
  INSERT INTO events (project_id, subject, type, event_time, source, id, seq,
                      specversion, subscription_id, value, received_at, properties)
  SELECT project_id, subject, type, event_time, source, id, seq, specversion,
         coalesce(subscription_id, ''), value, received_at, coalesce(properties, '')
  FROM postgresql('pg-host:5432', 'abaxus', 'events', 'user', 'password');
  ```

  Rows already present are merged away (ReplacingMergeTree), so the load
  can be repeated. Backing ClickHouse up (`clickhouse-backup` or snapshots)
  only shortens the time to refill it.
- **Restore drills**: an untested backup is not a backup. Restore into a
  scratch environment periodically and run `POST /v1/usage/verify` and
  `GET /v1/audit-logs/verify` against it — both are built specifically to
  catch silent corruption, so use them after a restore, not just in steady
  state.

## HA topology and replica safety

Abaxus Core is stateless: run N replicas of the binary behind a load
balancer, all pointing at the same Postgres primary (with read replicas if
you like, though nothing here reads from a replica today). All asynchronous
work — event aggregation (`internal/pgq`), subscription amendments
(`internal/domains/subscriptions`), webhook delivery
(`internal/webhooks`) — is driven by polling workers running identically in
every replica.

**Why replicas never double-process work**: every one of those workers
claims its next batch of work with the same pattern —

```sql
SELECT id FROM <table>
WHERE status = 'pending'
ORDER BY id
LIMIT $1
FOR UPDATE SKIP LOCKED
```

`FOR UPDATE SKIP LOCKED` means a row already locked by another replica's
in-flight transaction is invisible to this query rather than something to
wait for. Two replicas polling the same table at the same instant partition
the pending work between them automatically — there is no leader election,
no distributed lock, and no coordination protocol required. This is already
true in the code (`event_queue`, `webhook_deliveries`, and the amendment
worker all use it) — this section exists to document it as an intentional
property, not an accident.

**Crash recovery**: if a replica claims a batch (`status = 'processing'`)
and dies before acking it, the row is stuck, not lost. The cleanup pass
(`pgq.Worker.StartCleanup`, hourly) resets anything stuck in `processing`
past `QueueClaimDuration` back to `pending`, so another replica picks it up
on the next poll.

**What each replica caches, and for how long**: a replica keeps a few
answers in memory instead of asking Postgres on every request. A change to
one of them reaches every replica within its time to live, not at once.

| Cached | Time to live | Setting |
|---|---|---|
| API key resolution (by SHA-256 of the key) | 5 s; unknown keys at most 1 s | `security.api_key_cache_seconds` (`0` disables) |
| Metric ingest policy (clock skew, late-event policy) | 5 s | built in |

To revoke an API key, set `active = false` on its `api_keys` row: every
replica refuses it within `security.api_key_cache_seconds`.

## Events partitioning and retention (ADR-008)

`events` is RANGE-partitioned by `event_time` into monthly partitions
(`events_YYYY_MM`), with an `events_default` catch-all for anything outside
the maintained range (very old backfills, clock-skew edge cases). This is
the concrete mitigation for the single-Postgres scale ceiling: query
planning prunes to the relevant month(s) instead of scanning the whole
table, and retention becomes a `DROP TABLE` (metadata-only, instant) instead
of a `DELETE` (which would otherwise compete with ingest for I/O and leave
dead-tuple bloat behind).

- **Rollover**: `pgq.Worker.StartCleanup` (hourly) calls
  `ensureFuturePartitions`, keeping the next `partitionLookaheadMonths` (2)
  months of partitions always created ahead of "now" — ingest never blocks
  waiting on a missing partition.
- **Retention**: set `events.retention_months` (config) /
  `RetentionMonths` to the number of months of raw events you want to keep.
  `0` (the default) retains forever. The same cleanup pass drops whole
  partitions older than the cutoff via `dropExpiredPartitions`.
- **What retention does not affect**: `usage_aggregates` (materialised,
  independent of raw event retention), `audit_logs` (append-only, never
  pruned by this mechanism), and anything already exported via
  `POST /v1/usage/export` before the source partition was dropped.
- **The one-time partitioning migration is guarded, not repeated.**
  `internal/migrations` checks `pg_partitioned_table` before converting
  `events`, so restarting the process after the schema is already
  partitioned is a no-op, not a repeat of the conversion. The same guard
  pattern applies to the earlier CloudEvents-envelope cutover (checked via
  `information_schema.columns`) — neither destructive step re-runs once its
  target schema exists.

## Runtime and pool sizing

Measured on the bench stack (`bench/docker-compose.bench.yml`, direct mode,
API and PostgreSQL limited to 4 CPUs each, API memory limit 4 GiB, 13th Gen
Intel Core i9-13980HX). The figures are from that machine and that load; use
them as a starting point and confirm with your own metrics, not as universal
values. Raw data: `knowledge/performance/benchmarks/15-gc-and-pool/`.

**Go garbage collector.** The API's live heap under ingest load is small
(about 6 MB; the GC goal stayed under 20 MB), so with the default `GOGC=100`
the collector runs every few megabytes of allocation: about 160 collections
per bench run, 6 % of the API's CPU, with stop-the-world pauses under 1 ms
(about 10 ms in total per run).

| Setting | GC share of API CPU | API CPU per event, batch ingest | Notes |
|---|---:|---:|---|
| default (`GOGC=100`) | 5.8–6.0 % | 6.4–6.8 µs | |
| `GOMEMLIMIT=3600MiB` | 5.5–6.0 % | 6.4–7.3 µs | no effect: the heap never comes near the limit |
| `GOGC=200 GOMEMLIMIT=3600MiB` | 2.6–2.8 % | 5.6–5.7 µs | **recommended** |
| `GOGC=off GOMEMLIMIT=3600MiB` | 0 % | 5.7–5.8 µs | single-event ingest 12 % slower (heap grows without bound until the limit); not recommended |

Recommended: `GOGC=200`, and `GOMEMLIMIT` at about 90 % of the container's
memory limit. The memory limit is a safety net: if the heap ever grows
toward it, the collector runs more often instead of the process being killed.
Both are standard Go runtime environment variables; nothing in the
application reads them. Go sizes `GOMAXPROCS` from the container's CPU limit
by itself.

**Connection pool (`database.max_conns`, `DATABASE_MAX_CONNS`).** At 10,
20 and 40 connections, throughput and latency were the same within run-to-run
noise. With 10 connections, 14 of about 33,000 acquisitions had to wait, for
55 ms in total over the run. PostgreSQL's CPU was the limit, not the pool.
Size it as:

- at least `ingest_flushers` + `worker_concurrency` + about 4 for the API and
  the background workers (defaults: 4 + 4 + 4 = 12);
- the sum over all replicas below PostgreSQL's `max_connections` minus a
  reserve for administration (40 connections on a 4-CPU database neither
  helped nor hurt; beyond what the database runs in parallel they only wait);
- the default of 20 fits a database with 4 to 8 CPUs and one or two replicas.

Watch `billing_db_pool_empty_acquires_total` and
`billing_db_pool_acquire_seconds_total` (Prometheus `/metrics`): if waits
grow while the database still has CPU to spare, raise the pool; if the
database is saturated, a larger pool does not help.

| Deployment | API replicas × CPUs | PostgreSQL CPUs | `max_conns` per replica | `GOGC` | `GOMEMLIMIT` |
|---|---|---:|---:|---:|---|
| small | 1 × 2 | 2 | 12 | 200 | 90 % of memory limit |
| bench (measured) | 1 × 4 | 4 | 10–20 | 200 | 90 % of memory limit |
| medium | 2 × 4 | 8 | 16 | 200 | 90 % of memory limit |
| large | 4 × 4 | 16 | 16 | 200 | 90 % of memory limit |

Only the bench row was measured; the others follow the rules above.
