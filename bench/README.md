# Benchmarks

A repeatable harness for the paths that decide whether a billing engine is fast
**and** right: event ingestion, and the time until an event is visible in the
usage aggregates. Every run also checks, from the database, that every event was
counted exactly once. A fast run that miscounts fails.

```bash
make bench-up                                  # tuned PostgreSQL + ABAXUS, fixed CPU and memory
make bench-run                                 # all scenarios, 50k events, resets the tables first
make bench-run BENCH_ARGS="-scenario rest-batch -events 200000 -concurrency 64 -batch 500 -reset"
make bench-stats                               # top statements from pg_stat_statements
make bench-down
```

Ports are 18080 (API) and 15432 (PostgreSQL), so it runs beside a normal dev stack.
Benchmark another version with the same stack and generator:
`BENCH_BUILD_CONTEXT=/path/to/other/checkout docker compose -f bench/docker-compose.bench.yml up -d --build`.

## Scenarios

| Scenario | What it sends | What it proves |
|---|---|---|
| `rest-single` | one event per `POST /v1/events`, 64 concurrent clients | throughput and tail latency of the common SDK path, and how soon events are counted |
| `rest-batch` | 500 events per `POST /v1/events/batch` | bulk ingest throughput |
| `duplicates` | each event sent 5 times at the same instant, with no timestamp, from several threads | concurrent duplicates are counted once |
| `cross-channel` | the same event through single, batch and backfill | the endpoint is not part of the identity |

`duplicates` and `cross-channel` are correctness scenarios, capped at 5 000 events; their
rates are not throughput figures.

For each scenario the tool reports:

- **ack**: events per second until every request was acknowledged, and request latency percentiles;
- **e2e**: events per second until the aggregates account for every event. Its second figure is how long after the last acknowledgement the aggregates caught up (the freshness lag);
- **stored**: what the database holds (events, aggregate count and value, queue state);
- **correctness**: PASS only if events stored, aggregate count and aggregate value all equal what was sent, and no queue message was lost.

Events carry realistic dimensions (`model`, `region`, `direction` properties), spread over 100 customers by default (`-customers`).

## Results

Machine: 32-core Linux host, Docker. PostgreSQL 16 limited to 4 CPUs with its data on tmpfs, ABAXUS limited to 4 CPUs.
The load generator ran **on the same host**, so it competes for cores with the containers and the figures are conservative.
`synchronous_commit` was on. 100 000 events per run, 64 concurrent clients, `-reset` before each run.
Numbers for the "after" rows are three runs; the "before" rows are three runs of the previous version with the same stack, generator and parameters.

| | Before (`04839f8`) | After | Change |
|---|---|---|---|
| **rest-single**, events/s until counted | 2 244 to 2 398 | **20 500 to 21 000** | about 9x |
| rest-single, events/s acknowledged | 5 756 to 6 835 | 20 555 to 21 017 | about 3.3x |
| rest-single, request latency p99 | 60 to 64 ms | **7.2 to 7.9 ms** | about 8x lower |
| rest-single, aggregates caught up after last ack | **25 to 27 s** | **0.01 s** | |
| **rest-batch** (500/request), events/s until counted | 2 152 to 2 691 | **87 000 to 94 000** | about 35x |
| rest-batch, request latency p50 (500 events) | 3.9 to 4.2 s | **0.26 s** | about 16x lower |
| rest-batch, aggregates caught up after last ack | 24 to 33 s | 0.01 to 0.02 s | |
| **duplicates** (5 racing copies of 5 000 events) | **FAIL**: 8 181 stored | PASS: 5 000 stored | exactly once |
| **cross-channel** (3 endpoints, 5 000 events) | **FAIL**: 15 000 stored | PASS: 5 000 stored | exactly once |

A single hot customer (every event for one customer and metric, one aggregate row) ran at 22 800 events/s single and 70 000 batch with the earlier build of the same code; 1 000 customers ran at 18 300 and 52 000. The hot row is not the bottleneck.

### What changed, and what each change was worth

Measured one at a time where it could be.

1. **Atomic set-based write** (`eventstore.WriteBatch`): keys, events and aggregates in one transaction with `unnest` arrays, grouped aggregate upsert, ordered lock acquisition. In the first measurement after this change alone (5 000 events, 32 clients, so not the parameters of the table above) batch events counted per second rose from 1 200 to 8 400 to 12 700, and the lost and double-counted events disappeared.
2. **Direct write with group commit** (default when store and queue share Postgres): removes the queue table's insert, claim and delete from the hot path and answers duplicates definitively. Single-event events counted per second went from about 3 800 (queue-based) to about 18 000.
3. **Metric policy cache**: one query per metric per 5 s instead of one per event.
4. **Dropped the GIN index on `events.properties`**: nothing queried it, and with realistic properties it cost 12 to 20 percent of ingest (45 000 events/s without, 37 000 to 41 000 with, same run conditions).
5. **Dropped `idx_events_project`**: covered by `idx_events_subject_type` for every query the code runs; batch events counted per second rose from about 87 000 to between 91 000 and 96 000 (three runs each).
6. **Added `idx_events_subject_type` on fresh installs.** Fresh databases did not have it (the statement that created it ran against the table that partitioning then replaced). The exact-usage query used by invoicing, `WHERE subject AND type AND event_time range`, took **144 ms with a scan and 4.2 ms with the index at 5 million events**, and the scan grows with the whole table.

### Tuning measured

`INGEST_FLUSHERS` (parallel group-commit loops) on a 4-CPU PostgreSQL, 100 000 events:

| Flushers | rest-single e2e/s | rest-batch e2e/s |
|---|---|---|
| 2 | 8 544 | 45 054 |
| **4** | **17 865** | **73 462** |
| 8 | 5 579 | 59 880 |
| 16 | 4 079 | 30 185 |

More concurrent transactions than cores made it slower. Match it to the database's cores. These four runs were taken before the index changes above, hence lower absolute numbers.

### Where the time goes now

`EXPLAIN (ANALYZE, BUFFERS)` of the batch statement for 500 events: the `INSERT INTO events` is about 95 percent of the statement (about 34 ms of 36 ms), at roughly 22 buffer hits per row, which is index maintenance on the primary key, the identity key and the secondary indexes. The aggregate upsert is about 1.3 ms. Further ingest gains come from fewer or cheaper `events` indexes, or from an append-only log table without secondary indexes, not from the SQL around it.

## Sharded PostgreSQL experiment (2026-12-06)

Question: does the write path scale linearly when events are routed to independent shards by identity? Method: `bench/sharded/run.sh N scenario events runs` starts N complete ABAXUS shards (API plus PostgreSQL 16, both from the table above, 4 CPUs each) and drives each with its own `abaxus-bench` process at the same time. Every shard and the generators are **pinned to their own cores** (`cpuset`; generators on cores 24 to 31), on the same 32-core host. 200 000 events per shard (batch) or 100 000 (single), 64 clients per shard, `-reset` before each run, three runs per row, `synchronous_commit` on. Aggregate rate = total events divided by the slowest shard's time to counted. Every run passed the exactly-once correctness check.

| Shards | rest-batch events/s (counted) | vs 1 shard | efficiency | rest-single events/s (counted) | vs 1 shard | efficiency |
|---|---|---|---|---|---|---|
| 1 | 70 228 | 1.00x | 100% | 28 077 | 1.00x | 100% |
| 2 | 136 673 | 1.95x | 97% | 50 934 | 1.81x | 91% |
| 3 | 164 447 | 2.34x | 78% | 56 342 | 2.01x | 67% |

Worst p99 request latency across runs: batch 489 / 531 / 646 ms, single 4.5 / 5.0 / 7.1 ms (1 / 2 / 3 shards).

Reading it honestly:
- **Two shards scale almost linearly. Three do not**, and the cause is the host, not PostgreSQL: during a 3-shard run the generator cores were about 70 percent busy and the shard cores about 65 percent, so no core was saturated. The loss is most likely shared memory bandwidth and the network stack of one machine running 24 pinned cores of containers plus generators. A real test of more than two shards needs separate hosts.
- The single-shard figures here (70k batch, 28k single) differ from the table above (87 to 94k, 21k) because the setup differs: pinned cores, the generator on its own cores, a smaller PostgreSQL memory limit. Compare rows within this table, not with the one above.
- **What this does not test:** the routing layer, merging partial aggregates across shards at read time, `unique_count` and percentile metrics (which cannot be merged), rebalancing when shards are added, Citus itself, operating cost, or more than three shards. It shows only that the per-shard write path does not interfere with its neighbours up to two shards on this host.
- **Extrapolation, stated as such:** at about 70k batched events per second per shard, one million per second needs about 15 shards at 100 percent efficiency, and about 18 to 20 at the 78 percent seen here. That is 120 to 160 cores of database and API before routing, replicas or headroom. This is the cost the log-first design (ADR-019) is meant to beat, because it does not pay the index and WAL cost of every event on a transactional store.

## Stage 1 of the performance plan: one PostgreSQL node (2026-12-06)

`knowledge/05.performance-plan.md`, section 7. One change per run, three runs each, `-reset` before each, load generator pinned to cores 24 to 31, 4-CPU PostgreSQL and 4-CPU API (same stack as the first table), data on tmpfs. Baseline is `53a9525`.

| Step | rest-batch e2e/s (3 runs) | rest-single e2e/s (3 runs) |
|---|---|---|
| Baseline | 93 553 / 93 687 / 93 496 | 24 567 / 24 174 / 25 856 |
| Drop the `events` unique key (the key table is the only arbiter) | 113 518 / 119 629 / 115 453 (**+24%**) | 31 225 / 30 251 / 30 167 (**+22%**) |
| Binary 16-byte keys, BRIN on `created_at` | 127 308 / 129 542 / 130 016 (**+11%**) | 32 140 / 31 752 / 32 809 (+5%) |
| Shared locked entropy for ULIDs | 139 121 / 138 103 / 134 359 (**+6%**) | 33 119 / 31 428 / 34 338 (+2%) |
| **Total** | **about 137 000 (+47%)** | **about 33 000 (+32%)** |

Sustained: 3 000 000 events in one run at 137 000 events/s, correctness PASS. Of the binary-key step, about 3% is the BRIN replacing the `created_at` btree (measured alone: 119 500 batch, 31 700 single).

Found by profiling (`PPROF_ADDR`, opt-in, never on the public port; the bench stack publishes it on 16060): 34% of the API's CPU was `getrandom`, because every ULID built a new entropy reader from `crypto/rand`. One process-wide locked reader removed it. After that the 4-CPU PostgreSQL is the limit (about 3 of 4 cores busy, the key claim statement is the largest at 44% of statement time before the binary-key change).

Tried and not kept:

| Experiment | Result | Decision |
|---|---|---|
| Drop the `events` primary key `(seq, event_time)` | batch +8% (116 000 to 125 000), single none | Kept. `GET /v1/events` pages by `seq`; without an index it sorts the whole table. A cheaper index on a 16-byte `seq` is worth at most a few percent. |
| `INGEST_FLUSHERS` sweep after the changes | 3: 117 000 / 23 000; **4: 132 000 / 33 000**; 6: 136 000 / 21 600; 8: 110 000 / 10 000 | Four (the PostgreSQL core count) is still the optimum; batch gains a little at 6 and single falls sharply. |
| Hot customer (every event for one customer and metric) | 1 customer 145 000; 100 customers 137 000 (16 flushers: 74 000 against 78 000) | The in-place aggregate row is not a bottleneck at this size. Mergeable deltas (stage 3, ADR-022) are justified by the log tier, not by this node. |

Larger machine, same code, exactly-once PASS in every run, PostgreSQL and API pinned to separate cores, generator on cores 24 to 31:

| PostgreSQL cores + API cores | rest-batch e2e/s (3 runs) |
|---|---|
| 8 + 8 (not pinned) | 181 280 / 182 238 / 186 720 |
| **12 + 12 (pinned)** | **205 799 / 204 465 / 201 274** |
| 16 + 8 (pinned) | 173 323 / 180 347 / 173 067 (the API is starved) |

`rest-single` at 12 + 12 cores: 49 600 events/s with **p99 3.0 to 3.2 ms** at 64 clients; 62 800 (p99 4.7 to 5.1 ms) at 128; 72 800 (p99 7.5 to 7.8 ms) at 256.

**What this does not show.** The data directory is on tmpfs, so `fsync` costs nothing: a real NVMe disk will lower these figures, and the cost of `synchronous_commit` was not measured. The generator shares the 32-core host with the containers (pinned to separate cores, still one memory bus). The 16-byte key hash is a truncated SHA-256 (about 10^-13 chance of any collision among 10^13 keys, and a collision with different content is still reported as a conflict).

Not done in this round, and why: stored `properties` pruning to declared ones (changes what `GET /v1/events` returns and what an imported bundle's payload hash means, section 7.2 row 6 needs its own design); staging `COPY` (row 7); hash partitioning of the key table (row 8, pays off once the key index exceeds memory, not at 3 million keys); server settings (row 9, not measurable on tmpfs).

## Stage 2 of the performance plan: log and dedup (2026-12-06)

Redpanda as the log, the dedup stage with an embedded key store, a sink into PostgreSQL. How it works: `docs/pipeline.md`. Same 32-core host and the same generator as above (pinned to cores 24 to 31, `rest-batch`, 500 events per request, 64 clients, `-reset`), 1 000 000 events per run, PostgreSQL and Redpanda on tmpfs.
Stack: `docker-compose.bench.yml` plus `docker-compose.log.yml` (profile `stages`). **Four containers**: gateway (the API), stages (dedup and sink), PostgreSQL, Redpanda.

### What the stage 2 gate asks, and what was measured

| Gate item | Result |
|---|---|
| 500 000 events/s sustained for 1 hour | **Not met, and not reachable with PostgreSQL as the sink.** See the table: the pipeline is limited by PostgreSQL at 85 000 to 95 000 counted events/s on 4 PostgreSQL CPUs and 133 000 to 141 000 on 8. Direct mode reaches 137 000 on 4 and 205 000 on 12. Stage 3 (columnar sink, mergeable deltas) is what removes this ceiling. The 1-hour run was not done. |
| Kill a dedup node, a broker and a gateway during the run with zero lost and zero double-counted events | **Met at a smaller scale**: three drills of 2 000 000 events each, `kill -9`, producer retrying (`-retry`). All three PASS, exactly 2 000 000 events, aggregate count and value. Not done: a PostgreSQL kill (its data is on tmpfs), a multi-broker cluster, a drill during a 1-hour run. |
| Freshness under 3 s | 5 to 7 s at 4 + 4 + 4 CPUs after 1 000 000 events sent in 5 s (a backlog that clears in that time); **2.9 to 3.5 s** at 8 + 8 + 8. Single events: 0.01 to 0.02 s. At a rate below the sink's capacity there is no backlog. |
| Exactly-once scenarios | All of `test/ingest_guarantees_test.go` passes in log mode (third mode beside direct and queued). Bench `duplicates` and `cross-channel`: PASS. |

### Throughput

| Configuration (CPUs: gateway / stages / PostgreSQL / Redpanda) | Acknowledged events/s | Counted events/s (e2e) | Notes |
|---|---|---|---|
| 4 / 4 / 4 / 4, **all roles in the gateway process** (no split) | 157 000 to 158 000 | 74 000 to 76 000 | the gateway's 4 CPUs are shared by HTTP, dedup and sink |
| 4 / 4 / 4 / 4, split, first version (JSON decode in dedup) | 196 000 to 209 000 | 83 000 to 88 000 | stages at 390 percent CPU |
| 4 / 4 / 4 / 4, split, dedup reads headers only | 189 000 to 198 000 | **89 000 to 96 000** | three runs |
| same, plus Pebble tuned (no compression, 64 MB memtable) | 179 000 to 215 000 | 84 000 to 90 000 | no gain; kept (smaller compaction work) |
| 8 / 8 / 8 / 4 | 238 000 to 248 000 | **133 000 to 141 000** | stages 780 percent, PostgreSQL 750 percent at the end |
| Direct mode for comparison, 4 API + 4 PostgreSQL (Stage 1 table) | about 137 000 (acknowledged is counted) | about 137 000 | 8 CPUs, no log |

Single events (`rest-single`, 4 / 4 / 4 / 4, 100 000 to 200 000 events):

| Clients | Acknowledged events/s | Request p99 |
|---|---|---|
| 64 | 18 200 to 19 400 | 6.4 to 9.2 ms |
| 128 | 35 500 | 10.1 ms |
| 256 | **53 100** | **18.2 ms** |

Direct mode on 4 + 4 CPUs reaches 33 000 single events/s and no more, because every request waits for PostgreSQL. In log mode the request waits for the log (about 3 ms, the producer's 2 ms batch window plus the broker), so the rate is the number of clients divided by 3 ms and keeps growing with clients until the gateway CPUs are used up.

### The dedup stage alone

Gateway and dedup only, no sink, 4 000 000 events preloaded in the raw log, dedup on 4 CPUs and 8 partitions: **about 418 000 events/s** from first to last accepted record. That is the capacity of the stage whose cost the plan estimated; it is not what limits the pipeline here. At that rate one million events per second needs about 10 CPUs of dedup.

### What it showed

1. **The log does not raise the PostgreSQL ceiling; it moves the wait.** Acknowledged rate is 1.4 to 1.6 times direct mode's on the same gateway CPUs (split stack), because a request no longer waits for PostgreSQL. The counted rate on 4 PostgreSQL CPUs is **lower** than direct mode's (89 000 to 96 000 against about 137 000), at twice the CPUs in total. The sink does the same PostgreSQL work per event as direct mode; why it reaches only about two thirds of it is not isolated (candidates: smaller transactions than direct mode's group commit, and four busy containers sharing the host). The plan's cost target for stage 3 ("1M events/s on fewer than 120 cores") is untouched by this stage.
2. **Where the cost was.** A profile of the stages process under load: 54 percent in the dedup stage, of the whole process 30 percent in `pebble.Get` and 25 percent in JSON decoding; 19 percent in Pebble compaction (compressing random hashes); 13 percent in the sink. Reading only the key and two headers (no JSON decode in dedup) gave +6 percent counted events/s. Disabling compression and a larger memtable gave no measurable change once PostgreSQL was the limit.
3. **A failure found by the guarantees suite, not by thinking.** The first gateway answered a hint-detected conflict with 409 but did not write it to the log, so no anomaly was ever recorded. Fixed: a conflict is answered at once and still published. The plan's rule "a conflict is never silently dropped" now has a test in log mode.
4. **Bench hygiene.** `-reset` truncates PostgreSQL but not the log. After a code change the Redpanda state must be recreated (`docker compose down`), or the old records replay into the reset database and the run measures the backlog (this happened once; the affected runs were discarded).

### Failure drills (`bench/chaos.sh`)

2 000 000 events, 500 per request, 64 clients that retry until acknowledged. The component is killed with `kill -9` 2.5 s into the run and restarted 3 s later. Key store and broker data are on volumes (`docker-compose.chaos.yml`), not tmpfs, so a restart keeps them and every commit is a real fsync.

| Killed | Result | Counted until | Note |
|---|---|---|---|
| stages (dedup and sink) | PASS: 2 000 000 events, aggregate count and value | 38.8 s after the last acknowledgement | restart resumes from the committed offsets |
| gateway | PASS | 14.1 s | requests in flight failed and were retried by the producer; p99 3.3 s |
| Redpanda (one broker, `acks=all`) | PASS | 40.5 s | producer p99 4.5 s during the outage |

A first attempt killed Redpanda with its data on tmpfs: 28 032 acknowledged events were lost with the broker, as expected for one replica on a volatile disk. That says nothing about the design; it is why the chaos stack puts the broker on a volume, and why production needs `replication: 3`.

### Caveats

- tmpfs: PostgreSQL's fsync and the key store's fsync are free in the throughput tables. The chaos runs use a disk volume for the key store and the broker, but PostgreSQL stays on tmpfs.
- Single broker, replication 1. Replication 3 with `min.insync.replicas=2` adds a network round trip per acknowledgement; not measured.
- The generator shares the host with the containers (cores 24 to 31 for the generator, the rest shared by four containers), so every figure is conservative and noisier than the Stage 1 runs.
- Runs are 1 000 000 events (4 to 10 seconds), not the hour the gate asks for. Steady-state behaviour of the key store (compaction, a key set larger than memory) is not measured.
- Not tried: more partitions, several dedup processes, several sink processes against one PostgreSQL, `PIPELINE_SINK_WORKERS` sweep, a PostgreSQL sink that skips the key claim (the dedup stage is already the arbiter; this is stage 3 territory).

## ClickHouse event-store experiment (2026-12-24)

ClickHouse 25.8 as event store, measured on its own tool: about 3.0M rows/s on 8 CPUs (2.25M sustained over 300M rows), 64 bytes per event, exact customer-month queries in 4 to 8 ms at 300M rows, and exact replay after `kill -9` in 8 of 8 trials. Tables, method and caveats: `bench/clickhouse/README.md`. Decision: `knowledge/05.performance-plan.md`, section 10.2.

## Published figures from other engines

These are what each vendor or a competitor says. **None were measured here, none use this workload, and they are not comparable to the table above.** They are listed so you know what to measure against; see "Comparing" below.

| Engine | Figure | Source and caveat |
|---|---|---|
| Lago | about 10 000 events/s on REST batch; 1 to 3 million events/s on Kafka or Redpanda with ClickHouse Cloud | Lago's own performance guide, as quoted in search results. Third parties report 12 500 and 15 000 for default configurations |
| OpenMeter | "millions of events per second" | ClickHouse's case study of OpenMeter on ClickHouse Cloud. A capability claim, not a measured benchmark; I found no published OpenMeter benchmark with a number |
| Metronome | about 110 000 events/s by default | Reported by Orb, a competitor |
| Orb | 250 000+ events/s stress-tested | Orb's own blog |
| Flexprice | 60 000+ events/s out of the box; "1 million events/s" on its hosted service | Flexprice's own pages |

Two cautions apply to all of them. Several are burst or ceiling figures on managed or clustered infrastructure, while the table above is a sustained single-node figure including the time to make events visible in aggregates. And a vendor figure rarely says whether duplicates are handled, whether rating keeps up, or how soon an event is visible.

## Comparing against OpenMeter, Lago and others

**Not done.** A claim of "faster than X" needs X running on the same hardware, with the same events and the same definition of "counted". This harness does the ABAXUS side and the correctness check. To add an engine, implement the scenarios against its ingest API (OpenMeter: `POST /api/v1/events`, CloudEvents, batch content type `application/cloudevents-batch+json`; Lago: `POST /api/v1/events/batch`) and its read API for the "counted" side, then run both stacks with the same CPU and memory limits, the generator on a separate machine. Until then the honest statement is the table above and the figures in the vendors' own materials, kept apart.

## What these numbers do not cover

- Kafka, OTLP and database-poller ingest (only REST is benchmarked here; Kafka ingestion has a correctness test in `test/e2e_kafka_ingest_test.go`);
- reads: exact usage at volume was measured once (5 million events, one query), not under concurrent ingest; invoice generation and aggregation recompute are not benchmarked;
- more than one API replica or a replicated database; durability with a synchronous replica (the figures above use a single PostgreSQL with `synchronous_commit=on`, WAL on tmpfs, so they omit disk flush cost);
- sustained runs longer than a few seconds: autovacuum, partition growth and checkpoint behaviour over hours are untested;
- ClickHouse and TimescaleDB stores.

The tmpfs data directory removes disk latency from the numbers on purpose. On real storage, expect lower figures, dominated by the commit flush; group commit is what keeps that cost shared.
