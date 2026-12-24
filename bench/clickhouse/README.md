# ClickHouse event-store experiment (2026-12-24)

Experiment (b) of decision 6 in `knowledge/05.performance-plan.md`. It measures ClickHouse as the event store for tiers M and L, with no production code. The tool is a stand-alone Go module (`chbench`, standard library only) that speaks RowBinary over the ClickHouse HTTP interface.

## Setup

- ClickHouse 25.8, MergeTree, `PARTITION BY toYYYYMM(event_time)`, `ORDER BY (project_id, subject, type, event_time)`, LZ4 (the default codec). Twelve columns, matching the `events` table of the PostgreSQL store.
- Data on Docker named volumes (real disk). The PostgreSQL benchmarks ran on tmpfs, so this is the harsher setting for ClickHouse.
- One 32-core host. ClickHouse containers are pinned with `CH_CPUS` and `CH_CPUSET`. The generator is pinned to cores 24 to 31. Encode-only it produces about 10.8 million rows/s, so it is not the limit. Wire size is about 186 bytes per row.
- 3000 customers, so group cardinality is low (see "Not measured").

```bash
cd bench/clickhouse
CH_CPUS=8 CH_CPUSET=0-7 docker compose up -d ch1
go build -o chbench .
./chbench init
./chbench insert -rows 20000000 -workers 8 -batch 100000 -out result.json
./chbench stats
./chbench query
./chbench fresh
./chbench replay -rows 6000000 -container <ch1 container>
docker compose --profile shards up -d      # three nodes: ch1 18123, ch2 18124, ch3 18125
./chbench insert -hosts http://localhost:18123,http://localhost:18124,http://localhost:18125 -rows 90000000 -workers 24 -batch 100000 -out result.json
```

Flags such as `-hosts` go after the subcommand. Result files are `result-*.json` in this directory.

## Insert rate

Synchronous inserts, 100k-row batches, 8 workers, one node.

| ClickHouse CPUs | Rows | Rows/s |
|---|---|---|
| 4 | 40M | 1.56M |
| 8 | 20M | 2.9M to 3.1M |
| 12 | 40M | 4.1M |
| 16 | 40M | 4.9M |

Sustained: 300M rows on 8 CPUs ran at 2.25M rows/s (133 s). Parts stayed between 53 and 77 and the rate stayed between 2.0M and 2.3M rows/s throughout, so merges kept up.

Batch size on 8 CPUs, 20M rows:

| Batch rows | Rows/s | p50 batch latency |
|---|---|---|
| 1,000 | 1.16M | 5 ms |
| 10,000 | 2.17M | 29 ms |
| 100,000 | 2.91M | 192 ms |
| 1,000,000 | 2.48M | 1886 ms |

100k rows per batch is the sweet spot. Below 10k the rate falls by half, above 100k it falls without gaining anything.

Three independent nodes of 8 CPUs each, 24 workers, 90M rows: **5.26M to 5.42M rows/s**, p99 batch latency about 0.92 s. This did not repeat reliably. One run with 32 workers fell to 1.16M rows/s (p99 13.5 s), and a later back-to-back repeat gave 2.3M (p99 4.8 s). Merge pressure after a previous run, or oversubscribing the host's 32 cores, is the likely cause; it was not isolated. A third repeat was interrupted. **Treat 5.3M as a best case and 2.2M per 8-CPU node as the planning figure.**

## Storage

On 300M rows: 63.8 to 65.8 compressed bytes per event (LZ4), 149.8 uncompressed, ratio 2.3. By column per event: `seq` 23.6 bytes, `id` 18.6, `properties` 7.7, `received_at` 6.0, `event_time` 6.0, `value` 3.05, the rest near zero. The two incompressible identifiers (`seq` and `id`) are 65 percent of the total. A zstd codec was not measured.

## Queries

300M rows, 8 CPUs, best of several runs, after merges settled.

| Query | Time |
|---|---|
| Customer-month `sum` and `count`, exact (100k-event customer) | 3.7 ms |
| Customer-month `unique_count`, exact | 7.7 ms |
| Customer-month `p95`, exact | 4.6 ms |
| All metrics of one customer-month | 5.8 ms |
| Drill-down, last 50 events | 6.7 ms |
| Export of one customer-month | 7.9 ms |
| Whole project-month recompute, all customers and metrics (300M rows scanned, 12.6 GB) | 1.68 s |
| Whole project-month `unique_count` per customer and metric | 6.3 s |

At 20M rows the same customer-month queries took 2 ms, 117 ms (the project-month recompute) and 408 ms (`unique_count`). Exact answers are cheap because the sort key puts one customer's month in a contiguous range.

## Freshness

Time from acknowledged insert to queryable: **10.6 ms p50 (p95 12.7 ms)** for a synchronous insert. With `async_insert` and `wait_for_async_insert=1`: 69.9 ms p50 (p95 72.6 ms). The batched sink should use synchronous inserts.

## Idempotent replay

The sink inserts with `insert_deduplicate=1` and an `insert_deduplication_token` derived from the batch. The same batch and token sent twice, with no failure in between, produced one copy.

Crash drill: `kill -9` on the server during a 6M-row insert, at 20 to 95 percent progress, restart, then replay the same batch with the same token. **8 of 8 trials ended at exactly 6,000,000 rows.** An earlier 3M-row series ended exact 5 of 5 (nothing was visible after restart in those).

What this shows and what it does not:

- Token deduplication is a **block-level** mechanism, not the offset high-water mark of section 6.4. It worked because the replayed batch is byte-identical and has the same token. The sink must therefore cut batches deterministically from the log (fixed partition and offset range, token `partition:firstOffset:lastOffset`), so a replay produces the same blocks.
- After a crash and before the replay, **part of the batch was visible**: 0.5M to 5M of the 6M rows. A reader that queries in that window sees a partial batch. Billing reads must wait for the sink watermark (the delta and watermark design of section 6.5 already requires this).
- The deduplication window is finite. The test used `non_replicated_deduplication_window=10000`; a replay older than the last 10,000 blocks is not caught. A durable offset record is still needed for recovery beyond that window.

## Not measured

- The ClickHouse adapter and driver path. The existing adapter still cannot start (the driver is never imported in `main.go`), and the experiment uses its own client.
- zstd, and any codec other than LZ4.
- A replicated cluster. The three-node run used independent shards, with no replication and no distributed table.
- Real ingestion from the log. The generator wrote directly.
- Merge pressure beyond 300M rows.
- `ReplacingMergeTree`, TTL and retention.
- High-cardinality customers. Only 3000 groups were used. One million customers changes the project-month recompute and the index size.
