#!/usr/bin/env bash
# Usage: bench/sharded/run.sh <shards 1-3> <scenario> <events-per-shard> <runs>
# Starts N shards, drives each with its own abaxus-bench process at the same time (generators pinned to
# cores 24-31), and writes per-shard JSON plus a summary to bench/results/sharded-<scenario>-<N>shards-<run>.json
set -euo pipefail
N=${1:?shards}; SCEN=${2:?scenario}; EV=${3:-100000}; RUNS=${4:-3}
cd "$(dirname "$0")/../.."
mkdir -p bench/results /tmp/abaxus-shard-bench
go build -o /tmp/abaxus-shard-bench/abaxus-bench ./cmd/abaxus-bench
SERVICES=(); for ((i=0;i<N;i++)); do SERVICES+=("db$i" "api$i"); done
docker compose -f bench/sharded/docker-compose.shards.yml up -d --build --wait "${SERVICES[@]}" >/dev/null
for ((r=1;r<=RUNS;r++)); do
  pids=(); start=$(date +%s.%N)
  for ((i=0;i<N;i++)); do
    BENCH_API_URL=http://localhost:$((18081+i)) \
    BENCH_DATABASE_URL="postgres://billing:billing@localhost:$((15433+i))/billing?sslmode=disable" \
    taskset -c 24-31 /tmp/abaxus-shard-bench/abaxus-bench -scenario "$SCEN" -events "$EV" -concurrency 64 -batch 500 -reset \
      -out "bench/results/sharded-$SCEN-${N}sh-run$r-shard$i.json" >"/tmp/abaxus-shard-bench/s$i.log" 2>&1 &
    pids+=($!)
  done
  for p in "${pids[@]}"; do wait "$p"; done
  end=$(date +%s.%N)
  echo "run $r: $N shards, wall $(echo "$end - $start" | bc) s"
done
