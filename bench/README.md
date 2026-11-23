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
