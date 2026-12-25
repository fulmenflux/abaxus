# The log pipeline (tier M)

Direct mode (the default) stores and counts an event inside the request, on one PostgreSQL node. The log pipeline moves the firehose off that path: an event is acknowledged when it is **durable in a log**, and separate roles decide and count it a few milliseconds later. Use it when one PostgreSQL node cannot keep up with the acknowledgement rate you need, when PostgreSQL maintenance must not stop ingest, or as the first step towards the columnar tier (`knowledge/05.performance-plan.md`).

It is **off by default**. Nothing changes until `INGEST_MODE=log` and brokers are configured.

```
 producers -> [gateway] -> raw log -> [dedup stage] -> accepted log -> [sink] -> PostgreSQL
              (HTTP)      by identity   key store       by customer     events + aggregates
                                           \-> anomalies log -> [sink] -> ingest_anomalies
```

## 1. What the acknowledgement means

| | Direct mode | Log mode |
|---|---|---|
| `202` means | stored and counted | **durably in the log** (all in-sync replicas acknowledged) |
| New, duplicate, conflict | answered in the request | decided by the dedup stage; see below |
| Counted in `usage` after | immediately | normally under a second (`consistency: eventual`, `lag_seconds`) |
| Lost if a node dies | no | no |
| Counted twice if retried | no | no |

An event the gateway has published recently is answered at once as `idempotent: true`, or `409 IDEMPOTENCY_CONFLICT` if the same id carries different content, from a bounded in-memory hint. The hint is never the authority: a retry that reaches another gateway is simply decided by the dedup stage, and a **conflict is still written to the log** so it is recorded in `GET /v1/ingest/anomalies`.

## 2. Roles

One binary runs any combination of roles (`PIPELINE_ROLES=gateway,dedup,sink`).

| Role | Does | State | Scale by |
|---|---|---|---|
| **gateway** | validates, applies metric policy and caps, writes the raw log | none (a small recent-keys hint) | adding replicas |
| **dedup** | decides new, duplicate or conflict against its key shard | embedded key store on local disk | partitions: one owner per raw partition |
| **sink** | writes accepted events and aggregates to PostgreSQL, anomalies to `ingest_anomalies` | none | `PIPELINE_SINK_WORKERS`, PostgreSQL capacity |

The gateway needs `INGEST_MODE=log`. Dedup and sink need no HTTP traffic; run them as separate processes on their own CPUs for tier M (the benchmark does).

## 3. Why an event is counted exactly once

1. **Identity decides the partition.** The raw log is keyed by project and the 16-byte identity hash, so every copy of an event reaches the same partition, in order, and the same key store.
2. **The key store commits keys and offset together.** One synced write holds both. After a crash the store holds exactly the keys of the offsets it says it consumed, so replaying the tail decides the same verdicts.
3. **Outputs are published before the commit.** A crash in between re-emits the same accepted events. That is at-least-once between stages, on purpose: the opposite order could lose an acknowledged event.
4. **The sink absorbs the repeats.** It writes through the same key claim as direct mode (`WriteBatch`), in one transaction with the event and its aggregate. A repeat is a counted duplicate, not a second count. Offsets of the accepted log are committed only after PostgreSQL committed.

Verified by `internal/pipeline` (copies from two gateways, a crash between publish and commit, a restart mid-stream), by the whole `test/ingest_guarantees_test.go` suite in log mode, and by the failure drills in `bench/README.md` (kill -9 of the dedup+sink process, of the gateway and of the broker, each in the middle of 2 million events, with a producer that retries).

## 4. Setup

| YAML (`events.pipeline.`) | Env | Default | Meaning |
|---|---|---|---|
| `brokers` | `PIPELINE_BROKERS` | empty | Kafka-compatible brokers, comma separated. Redpanda is the reference. |
| `roles` | `PIPELINE_ROLES` | none | `gateway`, `dedup`, `sink` |
| `topic_prefix` | `PIPELINE_TOPIC_PREFIX` | `abaxus` | topics `<prefix>.raw`, `.accepted`, `.anomalies`, `.dead` |
| `partitions` | `PIPELINE_PARTITIONS` | `8` | partitions of raw and accepted; **fixes the number of key shards** |
| `replication` | `PIPELINE_REPLICATION` | `1` | use `3` in production; topics then get `min.insync.replicas=2` |
| `data_dir` | `PIPELINE_DATA_DIR` | `data/keystore` | key store; local NVMe, not a network disk |
| `dedup_partitions` | `PIPELINE_DEDUP_PARTITIONS` | all | partitions this process owns, e.g. `0-3,6` |
| `sink_workers` | `PIPELINE_SINK_WORKERS` | `4` | parallel PostgreSQL writers |
| `cache_mb` | `PIPELINE_CACHE_MB` | `64` | key store block cache |
| `record_format` | `PIPELINE_RECORD_FORMAT` | `json` | format the gateway writes to the raw log: `json` or `binary`; every role reads both |

Topics are created at start-up. Choose `partitions` for the growth you expect: changing it later re-keys the log.

## 5. Operating it

- **One owner per raw partition.** Assignment is static (`PIPELINE_DEDUP_PARTITIONS`). Two processes owning the same partition would decide from two key stores: never do that. There is no automatic failover yet; if a dedup node dies, start it again on the same disk, or restore its disk and start it (it replays from its committed offset).
- **The key store is state.** Back up its directory with the process stopped, or run it on a replicated volume. Losing it makes the dedup stage re-decide the raw log from the start; the sink still counts nothing twice, but the replay is slow and noisy. The raw log must therefore keep at least as much history as you are willing to replay.
- **Retention.** Keep the raw log longer than the longest outage you want to survive plus the replay time (days, not hours).
- **PostgreSQL down.** Producers keep being acknowledged; the sink retries the same batch with backoff and the log absorbs the backlog. Reads of usage go stale (`lag_seconds`). Nothing is skipped.
- **A record PostgreSQL refuses** for a reason that belongs to the data (SQLSTATE class 22 or 23) is isolated by bisection and, after three attempts, parked on `<prefix>.dead` with the reason in a header, and logged at error level. Usage is **not counted** for it until it is fixed and republished. There is no replay tool yet.
- **Record format.** The raw and accepted logs carry each event as JSON or as a compact binary record (one tag byte, then length-prefixed fields). Every role reads both, so a log holding both is normal during an upgrade and a replay of old records works. The binary record costs the gateway about a quarter of the JSON encode and the sink about a ninth of the JSON decode. To switch: upgrade every process to a version that reads binary records, then set `record_format: binary` on the gateways. To downgrade to a version that does not read them: set `json` on the gateways, wait until the sink has read every binary record (lag zero), then downgrade; an older sink would park binary records on the dead topic. Anomaly payloads and dead-topic records are always JSON.
- **Lag.** The freshness figure to watch is the distance between the raw log's end offset and the sink group's committed offset (`rpk group describe abaxus-sink`).

## 6. What this does not do yet

Stated so nobody assumes otherwise:

- No automatic rebalancing or fencing of dedup owners.
- The key store keeps every key; expiry past the idempotency horizon, cold segments and snapshots to object storage are stage 4 of the plan.
- The aggregate stage is not separate: the sink writes events and in-place aggregates in one transaction. Mergeable deltas, watermarks and the ClickHouse sink are stage 3. **Until then PostgreSQL is the ceiling of the pipeline** (`bench/README.md`).
- Log mode is a process-wide setting, not per project. The per-project `ingest_mode: direct` escape hatch of the plan is not built.
- Hard caps still read PostgreSQL aggregates (a few seconds old), as in direct mode; credit leases are stage 3.
- No Prometheus metrics for stage lag yet.
