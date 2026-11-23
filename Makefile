# SDK generation from the OpenAPI spec (api/openapi.yaml), Phase 5.
#
# Generated code is NOT committed — sdks/ is gitignored. Run `make sdk-gen`
# on demand (CI, a release job, or locally) whenever you need fresh clients.
# Requires Node (for npx) or Docker; openapi-generator-cli itself is fetched
# on the fly, no local Java/openapi-generator install needed.

SPEC := api/openapi.yaml
SDK_OUT := sdks
GENERATOR := npx --yes @openapitools/openapi-generator-cli generate

.PHONY: sdk-gen sdk-gen-go sdk-gen-ts sdk-gen-python sdk-clean

sdk-gen: sdk-gen-go sdk-gen-ts sdk-gen-python

sdk-gen-go:
	$(GENERATOR) -i $(SPEC) -g go -o $(SDK_OUT)/go \
		--additional-properties=packageName=abaxus,withGoCodegenComment=true

sdk-gen-ts:
	$(GENERATOR) -i $(SPEC) -g typescript-fetch -o $(SDK_OUT)/typescript \
		--additional-properties=npmName=@abaxus/sdk,supportsES6=true

sdk-gen-python:
	$(GENERATOR) -i $(SPEC) -g python -o $(SDK_OUT)/python \
		--additional-properties=packageName=abaxus_sdk

sdk-clean:
	rm -rf $(SDK_OUT)

# ── Benchmarks (see bench/README.md) ─────────────────────────────────────────

BENCH_COMPOSE := docker compose -f bench/docker-compose.bench.yml
BENCH_ENV := BENCH_API_URL=http://localhost:18080 BENCH_DATABASE_URL='postgres://billing:billing@localhost:15432/billing?sslmode=disable'
BENCH_ARGS ?= -scenario all -events 50000 -concurrency 64 -reset

.PHONY: bench-up bench-run bench-down bench-stats

bench-up:
	$(BENCH_COMPOSE) up -d --build --wait

bench-run:
	mkdir -p bench/results
	$(BENCH_ENV) go run ./cmd/abaxus-bench $(BENCH_ARGS) -out bench/results/$$(date +%Y%m%d-%H%M%S).json

# Top statements by total time, from pg_stat_statements (run after bench-run).
bench-stats:
	$(BENCH_COMPOSE) exec db psql -U billing -d billing -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements" -c "SELECT calls, round(total_exec_time::numeric) AS total_ms, round(mean_exec_time::numeric,3) AS mean_ms, left(query,90) AS query FROM pg_stat_statements ORDER BY total_exec_time DESC LIMIT 15"

bench-down:
	$(BENCH_COMPOSE) down
