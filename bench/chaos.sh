#!/usr/bin/env bash
# Kill one component of the log pipeline in the middle of a benchmark run and
# check that every acknowledged event is counted exactly once afterwards.
#
#   bench/chaos.sh stages|redpanda|gateway [events]
#
# The stack must be up (see docker-compose.chaos.yml). The generator retries
# nothing, so a request that failed during the outage is simply not acknowledged;
# the check is therefore on what WAS acknowledged: the database must hold
# exactly that, once.
set -euo pipefail
target=${1:?stages|redpanda|gateway}
events=${2:-1000000}
case $target in
  stages) svc=abaxus-bench-stages-1 ;;
  redpanda) svc=abaxus-bench-redpanda-1 ;;
  gateway) svc=abaxus-bench-api-1 ;;
  *) echo "unknown target $target" >&2; exit 2 ;;
esac
export BENCH_API_URL=${BENCH_API_URL:-http://localhost:18080}
export BENCH_DATABASE_URL=${BENCH_DATABASE_URL:-postgres://billing:billing@localhost:15432/billing?sslmode=disable}

(
  sleep "${CHAOS_DELAY:-2.5}"
  echo ">>> kill -9 $svc"
  docker kill "$svc" >/dev/null
  sleep "${CHAOS_DOWN:-3}"
  echo ">>> start $svc"
  docker start "$svc" >/dev/null
) &
taskset -c 24-31 go run ./cmd/abaxus-bench -scenario rest-batch -events "$events" -concurrency 64 -batch 500 \
  -reset -retry -drain "${CHAOS_DRAIN:-120s}" -out "bench/results/chaos-$target.json" 2>&1 | grep -E "^sent|^ack|^e2e|^stored|^correctness|transport"
wait
