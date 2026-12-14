# EventPulse: one entry point for the current pipeline (Stage 6: Scaling the Data Layer, complete; Stage 4-5 targets kept).
# `make` or `make help` lists every target.

SHELL := /bin/bash
.DEFAULT_GOAL := help

COMPOSE_CORE  := docker compose -f infra/compose/docker-compose.yml
# The core project is split into groups (infra/compose/docker-compose.yml includes them): runtime, monitoring, test.
COMPOSE_RUNTIME := docker compose -f infra/compose/docker-compose.runtime.yml
# Services of one group file (monitoring, test): resolved together with the runtime file they depend on, minus the
# runtime services. Expanded only when a recipe uses it.
group_services = $(shell cd infra/compose && comm -23 <(docker compose -f docker-compose.runtime.yml -f docker-compose.$(1).yml config --services | sort) <(docker compose -f docker-compose.runtime.yml config --services | sort))
COMPOSE_KAFKA := docker compose -f infra/compose/docker-compose.kafka.yml
PGMIGRATE     := pnpm --filter @eventpulse/pg-migrate
API           := pnpm --filter @eventpulse/ingest-api
ADMIN         := pnpm --filter @eventpulse/admin-api
RELAY         := pnpm --filter @eventpulse/outbox-relay
CHSINK        := pnpm --filter @eventpulse/sink-clickhouse
PROC          := pnpm --filter @eventpulse/processor
QAPI          := pnpm --filter @eventpulse/query-api
# Stage 4: ClickHouse tools read infra/compose/.env (passwords); variables already set in the environment win.
CH_ENV        := node --env-file-if-exists=infra/compose/.env
CH_EXEC       := docker exec -i ep-clickhouse sh -c
CORRECTNESS   := pnpm --filter @eventpulse/correctness-tests
STREAM        := pnpm --filter @eventpulse/stream-tests
UNIT_PACKAGES := --filter "./packages/*" --filter "./services/*" --filter "./tools/*" --filter "./tests/*" --filter "./chaos"
TOXI_URL      ?= http://localhost:8474
# S3-F9: Vitest JSON of the e2e suites, stamped (commit + source hash) into docs/generated/test-reports/<suite>.json
# by tools/guarantee-check, which CI checks against the committed source. Stamped also when the suite fails.
GCHECK        := node tools/guarantee-check/src/cli.ts
REPORT_TMP    := $(CURDIR)/.run/test-reports
json_report    = --reporter=default --reporter=json --outputFile.json=$(REPORT_TMP)/$(1).json
stamp          = s=$$?; $(GCHECK) stamp $(1) $(REPORT_TMP)/$(1).json; exit $$s

.PHONY: help
help: ## List targets
	@awk 'BEGIN {FS = ":.*## "} /^# ---/ {printf "\n%s\n", substr($$0, 7)} /^[a-z0-9-]+:.*## / {printf "  make %-22s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

# --- Pipeline ---
.PHONY: up down lag audit reset retire-pg-sink pg-drop-archive
up: ## Whole pipeline: containers (ClickHouse too), topics, migrations, schemas, tenants, build, ingest-api, admin-api, outbox-relay, sink-clickhouse, processor, query-api, rule-engine, notifier (+ webhook-sim in dev; WEBHOOK_SIM=0 skips it)
	scripts/up.sh
down: ## Stop the services gracefully (containers keep running)
	scripts/down.sh
lag: ## Consumer group lag per partition (default group sink-clickhouse; GROUP=processor ...)
	scripts/lag.sh $(if $(GROUP),--group $(GROUP))
audit: ## Load + reconciliation against ClickHouse (+ Path B vs reference): make audit RATE=500 DURATION=30s [RUN=a1b2c3d4] [RESEND=0.1] [AGG=off]
	@pnpm --filter @eventpulse/kafka-config --filter @eventpulse/clickhouse --filter @eventpulse/schema --filter @eventpulse/sink-common --filter @eventpulse/windowing --filter @eventpulse/agg-queries build >/dev/null
	RATE=$(or $(RATE),200) DURATION=$(or $(DURATION),30s) $(if $(RUN),RUN_ID=$(RUN)) $(if $(RESEND),RESEND_FRACTION=$(RESEND)) $(if $(AGG),AUDIT_AGG=$(AGG)) scripts/audit.sh run
reset: ## DESTRUCTIVE clean slate: empty events_raw and the aggregates, recreate topics, delete the groups (asks first)
	scripts/reset.sh
retire-pg-sink: ## S4-F9 one-off: drain the Postgres sink's groups, delete them, apply 0011 (events -> events_stage3_archive) [ARGS=--force]
	scripts/retire-pg-sink.sh $(ARGS)
pg-drop-archive: ## DESTRUCTIVE: drop events_stage3_archive (the Stage 1-3 events table, kept after S4-F9; asks first)
	scripts/retire-pg-sink.sh --drop-archive

# --- Infrastructure ---
.PHONY: infra-up infra-down runtime-up monitoring-up monitoring-down test-infra-up test-infra-down kafka-up kafka-down toxiproxy
infra-up: ## All core containers: runtime (Postgres, Redis ep-main + Sentinels, redis-cache, ClickHouse) + monitoring + test tooling + the edge (Envoy :8080) (then make toxiproxy)
	scripts/envoy-config.sh >/dev/null
	$(COMPOSE_CORE) up -d
infra-down: ## Stop and remove the core containers (data volumes are kept)
	$(COMPOSE_CORE) down
runtime-up: ## Only the runtime group: Postgres, Redis (ep-main + Sentinels, redis-cache), ClickHouse (docker-compose.runtime.yml)
	COMPOSE_IGNORE_ORPHANS=true $(COMPOSE_RUNTIME) up -d
monitoring-up: ## Start the monitoring group: Prometheus, node_exporter, Grafana, renderer, postgres/redis exporters
	$(COMPOSE_CORE) up -d $(call group_services,monitoring)
monitoring-down: ## Stop the monitoring group (e.g. to measure without its overhead); data volumes are kept
	$(COMPOSE_CORE) stop $(call group_services,monitoring)
test-infra-up: ## Start the test tooling group: Toxiproxy (then make toxiproxy)
	$(COMPOSE_CORE) up -d $(call group_services,test)
test-infra-down: ## Stop the test tooling group
	$(COMPOSE_CORE) stop $(call group_services,test)
kafka-up: ## 3 KRaft brokers + topic init + exporter
	$(COMPOSE_KAFKA) up -d
kafka-down: ## Stop the brokers
	$(COMPOSE_KAFKA) down
define toxi_proxy
	@curl -sf $(TOXI_URL)/proxies/$(1) >/dev/null \
	  && echo 'toxiproxy: proxy "$(1)" exists' \
	  || { curl -sf -X POST $(TOXI_URL)/proxies -H 'Content-Type: application/json' \
	         -d '{"name":"$(1)","listen":"0.0.0.0:$(2)","upstream":"$(3)","enabled":true}' >/dev/null \
	       && echo 'toxiproxy: proxy "$(1)" created'; }
endef
toxiproxy: ## Create the Toxiproxy proxies if missing: "pg" (:15434), "redis" (:16379), "redis-replica" (:16380), "redis-cache" (:16390), "registry" (:18081), "ch" (:18123), "webhook" (:18090); Stage 6: "pg-directory" (:15437), "pgbouncer" (:16432), "pg-replica" (:15436), "pg-shard-2..4" (:15442-4), "redis-rl-1..4" (:16401-4), "redis-cache-1..3" (:16411-3)
	$(call toxi_proxy,pg,15434,postgres:5432)
	$(call toxi_proxy,redis,16379,redis:6379)
	$(call toxi_proxy,redis-replica,16380,redis-replica:6379)
	$(call toxi_proxy,redis-cache,16390,redis-cache:6390)
	$(call toxi_proxy,registry,18081,host.docker.internal:8081)
	$(call toxi_proxy,ch,18123,clickhouse:8123)
	$(call toxi_proxy,webhook,18090,host.docker.internal:8090)
	$(call toxi_proxy,pg-directory,15437,pg-directory:5432)
	$(call toxi_proxy,pgbouncer,16432,pgbouncer:6432)
	$(call toxi_proxy,pg-replica,15436,postgres-replica:5432)
	$(call toxi_proxy,pg-shard-2,15442,pg-shard-2:5432)
	$(call toxi_proxy,pg-shard-3,15443,pg-shard-3:5432)
	$(call toxi_proxy,pg-shard-4,15444,pg-shard-4:5432)
	$(call toxi_proxy,redis-rl-1,16401,redis-rl-1:6401)
	$(call toxi_proxy,redis-rl-2,16402,redis-rl-2:6402)
	$(call toxi_proxy,redis-rl-3,16403,redis-rl-3:6403)
	$(call toxi_proxy,redis-rl-4,16404,redis-rl-4:6404)
	$(call toxi_proxy,redis-cache-1,16411,redis-cache-1:6411)
	$(call toxi_proxy,redis-cache-2,16412,redis-cache-2:6412)
	$(call toxi_proxy,redis-cache-3,16413,redis-cache-3:6413)

# --- Redis (Stage 5 step 0: "ep-main" = primary + replica + 3 Sentinels; redis-cache = config cache L2) ---
.PHONY: webhook-security-e2e redis-cli redis-sentinel-info redis-failover redis-failback redis-cache-cli redis-bench redis-test-int cache-test-int cache-e2e ratelimit-e2e limiter-failure-e2e isolation-test seed-isolation-tenants rule-engine-start rules-e2e webhook-sim notifier-start notifier-e2e ratelimit-test-int limiter-bench limiter-bench-smoke
redis-cli: ## redis-cli on the CURRENT primary of ep-main (asks Sentinel; ARGS="info replication" for one command)
	scripts/redis.sh cli $(ARGS)
redis-sentinel-info: ## Primary of ep-main, replica link and offset, what each of the 3 sentinels believes
	scripts/redis.sh info
redis-failover: ## Force a Sentinel failover of ep-main and wait for the new primary (prints how long it took)
	scripts/redis.sh failover
redis-failback: ## Make ep-redis (:6379) the primary again: REDIS_MODE=standalone services need it after a failover
	scripts/redis.sh failback
redis-cache-cli: ## redis-cli on redis-cache (:6390, allkeys-lru)
	docker exec -it ep-redis-cache redis-cli -p 6390 $(ARGS)
redis-bench: ## redis-benchmark against the ep-main primary: make redis-bench [ARGS="-q -n 200000 -t incr -P 16"]
	scripts/redis.sh bench $(ARGS)
cache-test-int: toxiproxy ## packages/cache integration tests (S5-F5): redis-cache L2 scripts, cross-node lease, L2 cut off via Toxiproxy
	pnpm --filter @eventpulse/cache build >/dev/null
	pnpm --filter @eventpulse/cache test:integration
cache-e2e: migrate-test ## Config cache end to end (S5-F5): admin-api + relay + ingest-api; invalidation lag, revoke -> 401, lost-invalidation bound, hit ratio
	pnpm --filter @eventpulse/correctness-tests pretest:e2e >/dev/null
	cd tests/correctness && npx vitest run --config ./vitest.config.e2e.ts test/cache-invalidation.e2e-spec.ts
ratelimit-e2e: migrate-test ## Ingest rate limit end to end (S5-F1): admin-api + relay + ingest-api; 20 of 30, limits change, 413; then 3 nodes direct + lease (tests/isolation)
	pnpm --filter @eventpulse/correctness-tests pretest:e2e >/dev/null
	cd tests/correctness && npx vitest run --config ./vitest.config.e2e.ts test/rate-limit.e2e-spec.ts
	cd tests/isolation && npx vitest run --config ./vitest.config.e2e.ts test/multi-node.e2e-spec.ts
limiter-failure-e2e: toxiproxy ## Limiter failure policy (S5-F4): Toxiproxy latency / cut per policy, recovery, a Sentinel failover under load (fails back after) -> docs/generated/limiter-failure.json
	pnpm --filter @eventpulse/ingest-api build >/dev/null
	cd services/ingest-api && npx vitest run --config ./vitest.config.e2e.ts test/limiter-failure.e2e-spec.ts
isolation-test: migrate-test ## Noisy neighbor (S5-F10): baseline / flood limits off / flood limits on, 60 s phases (SHORT=1: 20 s) -> docs/generated/isolation.json
	pnpm --filter @eventpulse/isolation-tests pretest:e2e >/dev/null
	cd tests/isolation && $(if $(SHORT),SHORT=1) npx vitest run --config ./vitest.config.e2e.ts test/noisy-neighbor.e2e-spec.ts
isolation-e2e: migrate-test ## tests/isolation (G19 multi-node, G25 noisy neighbor; SHORT=1: 20 s phases); writes the isolation-e2e report and docs/generated/isolation.json
	@mkdir -p $(REPORT_TMP)
	pnpm --filter @eventpulse/isolation-tests pretest:e2e >/dev/null
	$(if $(SHORT),SHORT=1) pnpm --filter @eventpulse/isolation-tests test:e2e $(call json_report,isolation-e2e); $(call stamp,isolation-e2e)
seed-isolation-tenants: ## Tenants + keys for loadtests/k6/multi-tenant.js (dev database, admin API on :8020) -> .run/isolation-tenants.env
	scripts/seed-isolation-tenants.sh $(N)
rule-engine-start: ## Rule engine on :8060 (services/rule-engine/.env), foreground (S5-F7)
	pnpm --filter @eventpulse/rule-engine build >/dev/null && cd services/rule-engine && node --env-file=.env dist/main.js
rules-e2e: migrate-test ## tests/rules end to end (S5-F7..F9, G22-G24): rule engine, notifier, webhook security; writes the rules-e2e report
	@mkdir -p $(REPORT_TMP)
	pnpm --filter @eventpulse/rules-tests pretest:e2e >/dev/null
	pnpm --filter @eventpulse/rules-tests test:e2e $(call json_report,rules-e2e); $(call stamp,rules-e2e)
webhook-sim: ## Webhook receiver with runtime modes on :8090 (S5-F8): POST /_control {mode, path?}, GET /_received; ARGS="--secrets whsec_..." verifies signatures (S5-F9)
	pnpm --filter @eventpulse/webhook-signing build >/dev/null && cd tools/webhook-sim && node src/cli.ts --port $(or $(PORT),8090) $(ARGS)
notifier-start: ## Notifier on :8070 (services/notifier/.env), foreground (S5-F8)
	pnpm --filter @eventpulse/notifier build >/dev/null && cd services/notifier && node --env-file=.env dist/main.js
webhook-security-e2e: migrate-test ## Webhook security suite (S5-F9): SSRF blocks at register / redirect / connect (DNS rebinding), signatures and secret rotation at the sim
	pnpm --filter @eventpulse/rules-tests pretest:e2e >/dev/null
	cd tests/rules && npx vitest run --config ./vitest.config.e2e.ts test/ssrf.e2e-spec.ts
notifier-e2e: migrate-test ## Notifier end to end (S5-F8): outcomes, timeouts, caps, duplicates, dlq, restart at each crash point
	pnpm --filter @eventpulse/rules-tests pretest:e2e >/dev/null
	cd tests/rules && npx vitest run --config ./vitest.config.e2e.ts test/notifier.e2e-spec.ts
ratelimit-test-int: ## packages/ratelimit integration tests (S5-F2): Lua scripts vs in-memory oracle, 100x50 concurrency, expiry (Redis db 15)
	pnpm --filter @eventpulse/ratelimit build >/dev/null
	pnpm --filter @eventpulse/ratelimit test:integration
limiter-bench: ## Limiter benchmark (S5-F2): make limiter-bench ARGS="--algorithms fixed,sliding,token,sliding-log,lease --pattern bursty --tenants 100 --duration 30s --concurrency 64" -> docs/generated/limiter-bench/
	pnpm --filter @eventpulse/ratelimit build >/dev/null
	node tools/limiter-bench/src/cli.ts $(ARGS)
limiter-bench-smoke: ## Bench smoke: every limiter 1 s against Redis db 15, the report is valid JSON (CI)
	pnpm --filter @eventpulse/ratelimit build >/dev/null
	pnpm --filter @eventpulse/limiter-bench test:integration
redis-test-int: ## packages/redis integration tests against the running Sentinel group (forces failovers, then fails back)
	pnpm --filter @eventpulse/redis build >/dev/null
	pnpm --filter @eventpulse/redis test:integration

# --- ClickHouse (S4-F1: clickhouse/migrations, tools/ch-migrate, docs/runbooks/clickhouse-sink-lag.md) ---
.PHONY: ch-up ch-client ch-migrate ch-migrate-test ch-status ch-parts ch-reset
ch-up: ## ClickHouse container (limits CH_CPUS / CH_MEM in infra/compose/.env), wait until healthy
	$(COMPOSE_CORE) up -d clickhouse
	@for i in $$(seq 1 60); do [ "$$(docker inspect -f '{{.State.Health.Status}}' ep-clickhouse)" = healthy ] && exit 0; sleep 1; done; echo "clickhouse not healthy after 60 s"; exit 1
ch-client: ## clickhouse-client in the container as the writer user (database eventpulse)
	@docker exec -it ep-clickhouse sh -c 'clickhouse-client --user "$$CLICKHOUSE_USER" --password "$$CLICKHOUSE_PASSWORD" -d "$${CLICKHOUSE_DB:-eventpulse}"'
ch-migrate: ## Apply pending ClickHouse migrations to the dev database (eventpulse)
	$(CH_ENV) tools/ch-migrate/src/cli.ts up
ch-migrate-test: ## Apply pending ClickHouse migrations to the test database (eventpulse_test)
	CLICKHOUSE_DB=eventpulse_test $(CH_ENV) tools/ch-migrate/src/cli.ts up
ch-status: ## Applied and pending ClickHouse migrations of the dev database
	$(CH_ENV) tools/ch-migrate/src/cli.ts status
ch-parts: ## Active parts, rows and size per table and partition (dev database)
	@$(CH_EXEC) 'clickhouse-client --user "$$CLICKHOUSE_USER" --password "$$CLICKHOUSE_PASSWORD" --queries-file /dev/stdin' < clickhouse/queries/diagnostics/parts.sql
ch-reset: ## DESTRUCTIVE: empty the dev ClickHouse database eventpulse (asks first), then make ch-migrate
	@read -r -p "Delete ALL data of ClickHouse database eventpulse? Type yes: " a && [ "$$a" = yes ] || { echo aborted; exit 1; }
	@$(CH_EXEC) 'clickhouse-client --user "$$CLICKHOUSE_USER" --password "$$CLICKHOUSE_PASSWORD" --queries-file /dev/stdin' < clickhouse/queries/diagnostics/reset-dev.sql
	$(MAKE) ch-migrate

# --- Path A and aggregate comparison (S4-F7: clickhouse/queries, tools/agg-compare, docs/design/path-a.md) ---
.PHONY: agg-compare agg-compare-all path-a-backfill ch-generate ch-bench ch-bench-drop
agg-compare: ## Compare two aggregate sources: make agg-compare ARGS="compare --tenant T --from 2026-11-28T10:00 --to 2026-11-28T11:00 --window 5m"
	@pnpm --filter @eventpulse/clickhouse --filter @eventpulse/windowing --filter @eventpulse/agg-queries build >/dev/null
	$(CH_ENV) tools/agg-compare/src/cli.ts $(or $(ARGS),help)
agg-compare-all: ## reference vs path-b for every window spec: make agg-compare-all TENANT=acme FROM=2026-11-28T10:00 TO=2026-11-28T11:00 [ARGS="--form argmax"]
	@test -n "$(TENANT)" -a -n "$(FROM)" -a -n "$(TO)" || { echo 'usage: make agg-compare-all TENANT=t FROM=iso TO=iso'; exit 64; }
	@pnpm --filter @eventpulse/clickhouse --filter @eventpulse/windowing --filter @eventpulse/agg-queries build >/dev/null
	$(CH_ENV) tools/agg-compare/src/cli.ts compare-all --tenant '$(TENANT)' --from '$(FROM)' --to '$(TO)' $(ARGS)
ch-generate: ## S4-F8 bench data: N synthetic events into eventpulse_bench (+ Path A views, Path B per day): make ch-generate N=100000000 (several GB)
	@pnpm --filter @eventpulse/clickhouse --filter @eventpulse/windowing --filter @eventpulse/agg-queries build >/dev/null
	$(CH_ENV) tools/ch-bench/src/cli.ts generate --n $(or $(N),100000000)
ch-bench: ## Dashboard query benchmark (the query API's SQL as query_api): p50/p95/p99 -> docs/generated/query-bench.json
	@pnpm --filter @eventpulse/clickhouse --filter @eventpulse/agg-queries build >/dev/null
	$(CH_ENV) tools/ch-bench/src/cli.ts run --iterations $(or $(ITER),50)
ch-bench-drop: ## Drop eventpulse_bench (frees the disk of ch-generate)
	$(CH_ENV) tools/ch-bench/src/cli.ts drop

path-a-backfill: ## One-off: copy events_raw rows older than the Path A views into their targets (refuses a 2nd run)
	@pnpm --filter @eventpulse/clickhouse --filter @eventpulse/windowing --filter @eventpulse/agg-queries build >/dev/null
	$(CH_ENV) tools/agg-compare/src/cli.ts backfill-path-a

# --- Database (db/migrations, through tools/pg-migrate; DATABASE_URL_DIRECT of services/sink-clickhouse/.env[.test]: Postgres itself, never PgBouncer) ---
.PHONY: migrate migrate-down migrate-test migrate-new
migrate: ## Apply pending migrations to the dev database (services/sink-clickhouse/.env)
	$(PGMIGRATE) migrate:up
migrate-down: ## Roll back the LAST migration on the dev database
	$(PGMIGRATE) migrate:down
migrate-test: ## Apply pending migrations to the test database (services/sink-clickhouse/.env.test)
	$(PGMIGRATE) migrate:test
migrate-new: ## New migration file: make migrate-new NAME=add_something
	@test -n "$(NAME)" || { echo "usage: make migrate-new NAME=add_something"; exit 2; }
	$(PGMIGRATE) migrate:new $(NAME)

# --- Stage 6 data layer (docs/plans/stage-6-server-build-plan.md) ---
# Three migration sets: core (db/migrations, the targets above), shards (db/shard-migrations, EVERY tenant shard:
# s1 = core :5434, s2..s4 :5442-5444) and directory (db/directory-migrations, pg-directory :5437).
.PHONY: migrate-all migrate-all-test migrate-shards migrate-shards-test migrate-directory migrate-directory-test migrate-status psql-core psql-directory psql-shard redis-ring-cli ring ring-show ring-reset redis-ring-int directory-seed directory-seed-test shards-show shard-bootstrap shard-bootstrap-test keys-reconcile migration-int migrate-tenant shard-parity-test sharding-int pgbouncer-admin pgbouncer-pools prom-rules-check prom-rules-test skew-int rebalance-measure rebalance partition-maint-test-int partition-maint-run pg-failover-status pg-failover-promote pg-failover-rebuild pg-failover-drill
migrate-all: migrate migrate-shards migrate-directory ## Every dev database: core, then every shard, then the directory
migrate-all-test: migrate-test migrate-shards-test migrate-directory-test ## Every TEST database (eventpulse_test, directory_test)
migrate-shards: ## db/shard-migrations on every dev shard (s1 = core records the baseline without running it)
	$(PGMIGRATE) -s migrate:shards
migrate-shards-test: ## db/shard-migrations on every shard's test database
	$(PGMIGRATE) -s migrate:shards:test
migrate-directory: ## db/directory-migrations on pg-directory (directory)
	$(PGMIGRATE) -s migrate:directory
migrate-directory-test: ## db/directory-migrations on pg-directory (directory_test)
	$(PGMIGRATE) -s migrate:directory:test
migrate-status: ## Applied / pending shard and directory migrations per database (dev)
	@$(PGMIGRATE) -s migrate:shards:status
	@$(PGMIGRATE) -s migrate:directory:status
psql-core: ## psql on the core database (shard s1): make psql-core [DB=eventpulse_test]
	docker exec -it ep-postgres sh -c 'psql -U "$$POSTGRES_USER" -d $(or $(DB),eventpulse)'
psql-directory: ## psql on pg-directory: make psql-directory [DB=directory_test]
	docker exec -it ep-pg-directory sh -c 'psql -U "$$POSTGRES_USER" -d $(or $(DB),directory)'
psql-shard: ## psql on a shard: make psql-shard N=2 [DB=eventpulse_test] (N=1 is the core database)
	@test -n "$(N)" || { echo "usage: make psql-shard N=2"; exit 2; }
	docker exec -it $(if $(filter 1,$(N)),ep-postgres,ep-pg-shard-$(N)) sh -c 'psql -U "$$POSTGRES_USER" -d $(or $(DB),eventpulse)'
redis-ring-cli: ## redis-cli on a ring node: make redis-ring-cli NODE=rl-2 PORT=6402 (rl-1..4 :6401-4, cache-1..3 :6411-3) [ARGS="info keyspace"]
	@test -n "$(NODE)" -a -n "$(PORT)" || { echo "usage: make redis-ring-cli NODE=rl-2 PORT=6402"; exit 2; }
	docker exec -it ep-redis-$(NODE) redis-cli -p $(PORT) $(ARGS)
SHARD_MIGRATOR := pnpm --filter @eventpulse/shard-migrator -s build:deps >/dev/null && node --env-file-if-exists=infra/compose/.env tools/shard-migrator/src/cli.ts
ring-show: ## S6-F5: Redis ring memberships (limiter, cache) from the directory, epochs, share of the ring and keys per node [ARGS="--source file"]
	$(SHARD_MIGRATOR) ring show $(ARGS)
ring: ## S6-F5: change a ring, e.g. make ring ARGS="add --ring limiter --node redis-rl-4" | "drain --ring limiter --node redis-rl-1 --move --remove" (docs/runbooks/redis-add-node.md)
	@test -n "$(ARGS)" || { echo 'usage: make ring ARGS="add|remove|drain|move|activate|reweight --ring limiter --node redis-rl-4 ..."'; exit 2; }
	$(SHARD_MIGRATOR) ring $(ARGS)
ring-reset: ## S6-F5: rings back to the seed nodes (infra/compose/redis/rings.json) with a newer epoch; running services follow
	$(SHARD_MIGRATOR) ring reset
directory-seed: migrate-directory ## S6-F5 (5b): register the compose shards (s1..s3 active, s4 spare) and the seed Redis rings in pg-directory (idempotent; make up does it)
	$(SHARD_MIGRATOR) directory seed
directory-seed-test: migrate-directory-test ## The same in directory_test (the sharding suites need it)
	$(SHARD_MIGRATOR) directory seed --env test
shards-show: ## S6-F5 (5b): the shard registry, map epoch and tenants per shard [ARGS="--env test"]
	$(SHARD_MIGRATOR) shards show $(ARGS)
shard-bootstrap: migrate-directory migrate-shards ## S6-F5 (5c): directory seed + every existing tenant placed on s1 + every API key indexed (idempotent; make up does it)
	$(SHARD_MIGRATOR) bootstrap
shard-bootstrap-test: migrate-directory-test migrate-shards-test ## The same for the test databases
	$(SHARD_MIGRATOR) bootstrap --env test
migration-int: toxiproxy shard-bootstrap-test ## S6-F6 tenant migration suites (tests/migration): copy, writes during the move, capture-off proof, crash points, lease takeover, abort; writes the migration-int report
	@mkdir -p $(REPORT_TMP)
	pnpm --filter @eventpulse/migration-tests test:int $(call json_report,migration-int); $(call stamp,migration-int)
migrate-tenant: ## S6-F6: plan a tenant migration: make migrate-tenant TENANT=t1 TO=s3 (a running tenant-migrator, :8100, moves it; status: make migrate-tenant-status)
	@test -n "$(TENANT)" -a -n "$(TO)" || { echo "usage: make migrate-tenant TENANT=t1 TO=s3"; exit 2; }
	pnpm --filter @eventpulse/tenant-migrator build >/dev/null
	cd services/tenant-migrator && node --env-file-if-exists=.env dist/cli.js migrate --tenant $(TENANT) --to $(TO)
migrate-tenant-status: ## S6-F6: active migrations, or one: make migrate-tenant-status [ID=m_...]
	pnpm --filter @eventpulse/tenant-migrator build >/dev/null
	cd services/tenant-migrator && node --env-file-if-exists=.env dist/cli.js status $(ID)
keys-reconcile: ## S6-F5 (5c): api_key_index vs the shards' api_keys, drift repaired (exit 2 when drift was found) [ARGS="--dry-run" / "--env test"]
	$(SHARD_MIGRATOR) keys reconcile $(ARGS)
redis-ring-int: toxiproxy ## S6-F5 Redis ring integration tests only (real ring nodes, database 15, Toxiproxy node cut)
	pnpm --filter @eventpulse/redis-ring --filter @eventpulse/cache --filter @eventpulse/ratelimit build >/dev/null
	pnpm --filter @eventpulse/sharding-tests test:int test/redis-ring.int-spec.ts
shard-parity-test: ## Every shard's tenant schema identical (test databases; make migrate-shards-test first)
	pnpm --filter @eventpulse/sharding-tests test:int test/schema-parity.int-spec.ts
sharding-int: toxiproxy migrate-test migrate-shards-test shard-bootstrap-test ## Stage 6 integration suites (tests/sharding): shard schema parity, PgBouncer (S6-F3), replica + read routing (S6-F2), partitions (S6-F1), Redis rings + shard directory (S6-F5), hot-tenant salting (S6-F7); writes the sharding-int report
	@mkdir -p $(REPORT_TMP)
	pnpm --filter @eventpulse/pg --filter @eventpulse/redis-ring --filter @eventpulse/cache --filter @eventpulse/ratelimit --filter @eventpulse/shard-router --filter @eventpulse/config-invalidator build >/dev/null
	pnpm --filter @eventpulse/admin-api --filter @eventpulse/outbox-relay --filter @eventpulse/ingest-api build >/dev/null
	pnpm --filter @eventpulse/sharding-tests test:int $(call json_report,sharding-int); $(call stamp,sharding-int)
skew-int: shard-bootstrap-test ## S6-F8 skew rules on real traffic (tests/skew): flood tenant over Kafka partitions unsalted / salted, heavy tenant over shards before / after its move; Prometheus evaluates the rules' expressions (scrape job eventpulse-test); writes docs/generated/skew.json
	@mkdir -p $(REPORT_TMP)
	pnpm --filter @eventpulse/pg --filter @eventpulse/shard-router --filter @eventpulse/outbox --filter @eventpulse/schema --filter @eventpulse/kafka-config build >/dev/null
	pnpm --filter @eventpulse/ingest-api build >/dev/null
	pnpm --filter @eventpulse/skew-tests test:int $(call json_report,skew-int); $(call stamp,skew-int)
rebalance-measure: ## S6-F9 measured rebalance on the DEV stack: add shard s4 then drain it under load (migrator killed midway) -> docs/generated/rebalance.json + docs/reports/stage-6-rebalance.md [SHORT=1] (ports 8000/8020/8100 must be free)
	pnpm --filter @eventpulse/rebalance-report -s build:deps >/dev/null
	$(if $(SHORT),SHORT=1) node --env-file-if-exists=infra/compose/.env tools/rebalance-report/src/cli.ts $(ARGS)
rebalance: ## S6-F9 rebalance plans: make rebalance ARGS="add-shard --shard s4 [--batch 5 --parallel 2 --prefix x]" | ARGS="show" | ARGS="pause|resume|abort|wait --plan rb_..." (a running tenant-migrator executes them)
	$(SHARD_MIGRATOR) rebalance $(ARGS)
pgbouncer-admin: ## PgBouncer admin console (:6432/pgbouncer): make pgbouncer-admin [ARGS="SHOW POOLS"] (SHOW CLIENTS|SERVERS|STATS|CONFIG, RELOAD, PAUSE db)
	docker exec -it ep-pgbouncer sh -c 'PGPASSWORD="$$POSTGRES_PASSWORD" psql -h 127.0.0.1 -p 6432 -U "$$POSTGRES_USER" pgbouncer $(if $(ARGS),-c "$(ARGS)")'
pgbouncer-pools: ## PgBouncer pools at a glance: clients active/waiting, server connections per database
	@docker exec ep-pgbouncer sh -c 'PGPASSWORD="$$POSTGRES_PASSWORD" psql -h 127.0.0.1 -p 6432 -U "$$POSTGRES_USER" pgbouncer -c "SHOW POOLS"'
prom-rules-check: ## promtool check rules on deploy/observability/rules (pinned Prometheus image; no running stack needed)
	docker run --rm -v "$(CURDIR)/deploy/observability:/w:ro" --entrypoint promtool prom/prometheus:v3.15.0 check rules $$(cd deploy/observability && ls rules/*.yml | sed 's|^|/w/|')
prom-rules-test: ## promtool unit tests of the alert and recording rules (deploy/observability/tests/*.test.yml; one source for compose and k8s)
	docker run --rm -v "$(CURDIR)/deploy/observability:/w:ro" --entrypoint promtool prom/prometheus:v3.15.0 test rules $$(cd deploy/observability && ls tests/*.test.yml | sed 's|^|/w/|')
partition-maint-test-int: ## partition-maint integration tests (S6-F1): create ahead, retention, safety, DEFAULT repair, lock_timeout, on throw-away tables of the test database
	pnpm --filter @eventpulse/partition-maint build >/dev/null
	pnpm --filter @eventpulse/partition-maint test:integration
partition-maint-run: ## One partition-maint pass now (the running service, :8110) and its report
	@curl -sf -X POST localhost:8110/debug/run | python3 -m json.tool
pg-failover-status: ## Core pair: which node the directory marks primary, each node's role, streaming state and lag, PgBouncer's core hosts
	scripts/pg-failover.sh status
pg-failover-promote: ## FENCE the core primary (stop it) and promote the standby; repoint PgBouncer (S6-F2, docs/runbooks/failover.md)
	scripts/pg-failover.sh promote
pg-failover-rebuild: ## Rejoin the fenced old primary as a standby of the new one (pg_rewind)
	scripts/pg-failover.sh rebuild-replica
pg-failover-drill: ## Scripted drill: promote, writes through PgBouncer, old primary refuses to start, rewind, failback, rewind
	scripts/pg-failover.sh drill

# --- Stage 7 infrastructure and operations (docs/plans/stage-7-server-build-plan.md, deploy/, docs/design/deployment.md) ---
# Tool pins: mise.toml (checksums in mise.lock). The mise shims go first on PATH so every target uses the pinned
# versions even in a shell without `mise activate`. The rest of the Stage 7 targets are added by their steps.
export PATH := $(or $(MISE_DATA_DIR),$(HOME)/.local/share/mise)/shims:$(PATH)
.PHONY: tools-check tools-install mem-sample
tools-check: ## S7 step 0: every mise.toml pin installed, plus docker, buildx, the promtool image (Helm plugins reported)
	scripts/tools-check.sh
tools-install: ## S7 step 0: mise (if missing), `mise install --locked`, buildx plugin [PLUGINS=1: helm-diff, helm-unittest]
	PLUGINS=$(PLUGINS) scripts/install-tools.sh
mem-sample: ## S7 step 0: peak memory of compose containers and make-up services, sampled during DURATION s (default 72); run it next to a load
	scripts/mem-sample.sh $(or $(DURATION),72) $(or $(INTERVAL),4)

# S7 step 1a (S7-F1): images (deploy/docker/Dockerfile.node, list and budgets in deploy/docker/images.json)
.PHONY: images images-check images-scan apps-up-containers apps-down-containers apps-ps-containers
images: ## S7-F1: build every image (tags sha-<git sha>[-dirty] and :local) [IMAGES="ingest-api notifier"] [NO_CACHE=1] [PUSH=1 REGISTRY=...]
	scripts/k8s/images.sh $(IMAGES)
images-check: ## S7-F1: every image within its size budget, non-root, starts with a read-only root filesystem [IMAGES=...] [TAG=sha-...]
	scripts/k8s/images-check.sh $(IMAGES)
images-scan: ## S7-F1: trivy on every image: no CRITICAL (fixable) vulnerability or baked-in secret without a dated exception (.trivyignore.yaml)
	scripts/k8s/images-scan.sh $(IMAGES)
apps-up-containers: ## S7-F1: make up's data plane, migrations and seeds, then the services as containers (deploy/compose/docker-compose.apps.yml)
	APPS=containers scripts/up.sh
apps-down-containers: ## S7-F1: stop the service containers (SIGTERM, 30 s grace: the graceful drain)
	docker compose -f deploy/compose/docker-compose.apps.yml down
apps-ps-containers: ## S7-F1: the service containers, state and health
	docker compose -f deploy/compose/docker-compose.apps.yml ps

# S7 step 1b (S7-F1): configuration through the environment, documented from what the code reads
.PHONY: config-docs config-docs-check lifecycle-e2e
config-docs: ## S7-F1: regenerate services/<name>/CONFIG.md from the variables each loadConfig reads (build the services first)
	node tools/config-docs/src/cli.ts
config-docs-check: ## S7-F1: fail when a CONFIG.md is stale or a variable read has no description comment (CI)
	node tools/config-docs/src/cli.ts --check
lifecycle-e2e: ## S7-F1 (G34, G35): liveness independence (Toxiproxy cuts), SIGTERM under load (ingest-api), consumer handover on SIGTERM (test databases); writes the lifecycle-e2e report
	@mkdir -p $(REPORT_TMP)
	pnpm --filter @eventpulse/lifecycle-tests pretest:e2e >/dev/null
	pnpm --filter @eventpulse/lifecycle-tests test:e2e $(call json_report,lifecycle-e2e); $(call stamp,lifecycle-e2e)

# S7 step 2a (S7-F8): structured logs, standard metrics, cardinality guard
.PHONY: lint-console metrics-lint metrics-lint-cloud observability-int dashboards
OXLINT := services/ingest-api/node_modules/.bin/oxlint
lint-console: ## S7-F8: no console.* in service code and the dashboard (CLIs excepted): every line goes through packages/logger
	$(OXLINT) -A all -D no-console --ignore-pattern '**/*.spec.ts' --ignore-pattern '**/*.spec.tsx' --ignore-pattern '**/cli.ts' services/*/src apps/*/src
metrics-lint: ## S7-F8: cardinality guard over the running services (make up): forbidden labels, caps, series budget [ARGS="--budget 2000 url..."]
	node tools/metrics-lint/src/cli.ts --profile local $(ARGS)
metrics-lint-cloud: ## S7-F8: the same with the cloud caps (services started with METRICS_TENANT_LABELS=off)
	node tools/metrics-lint/src/cli.ts --profile cloud $(ARGS)
observability-int: ## S7-F8: standard metrics, cardinality guard, JSON logs, trace e2e (event + outbox chain), dashboards no-data, tracing overhead (needs make up)
	pnpm --filter @eventpulse/observability-tests test:int
dashboards: ## S7-F8: regenerate the Stage 7 Grafana dashboards (deploy/observability/dashboards/stage-7/*.json; Grafana reloads them in 30 s)
	python3 deploy/observability/dashboards/stage-7/generate.py

# S7 steps 4a / 4b (S7-F9): SLOs, burn-rate alerts, alert routing, runbooks
.PHONY: slo-gen slo-check alertmanager-test alerting-int
slo-gen: ## S7-F9: deploy/observability/slo.yaml -> rules/slo.generated.yml + the tables of docs/slo.md and docs/alerts.md
	node tools/slo-gen/src/cli.ts generate
slo-check: ## S7-F9 (CI): generated files up to date; every page has a runbook with the required sections; promtool tests
	node tools/slo-gen/src/cli.ts check
	$(MAKE) prom-rules-test
alertmanager-test: ## S7-F9: amtool check-config + routes (page -> pager, ticket -> tickets, Watchdog -> deadman, info -> nowhere)
	scripts/alertmanager-test.sh
# S7 step 5 (S7-F6): Envoy at the edge
.PHONY: envoy-config envoy-validate edge-int
envoy-config: ## S7-F6: render compose's Envoy config (.run/envoy/envoy.yaml) from deploy/envoy/envoy.yaml (the template shared with k8s)
	scripts/envoy-config.sh
envoy-validate: ## S7-F6 (CI): render compose's and the Kubernetes Envoy config and run envoy --mode validate on both
	VALIDATE=1 scripts/envoy-config.sh
edge-int: ## S7-F6 live (needs make up): keep-alive reuse, health checks, outlier ejection, retries, timeouts, h2c, overhead
	pnpm --filter @eventpulse/observability-tests exec vitest run --config ./vitest.config.int.ts test/edge.int-spec.ts
alerting-int: ## S7-F9 live (needs make up): SLIs with data, canary, a burn-rate page end to end (test profile), inhibition, deadman
	pnpm --filter @eventpulse/observability-tests exec vitest run --config ./vitest.config.int.ts test/alerting.int-spec.ts

# S7 steps 3a / 3b (S7-F2): the whole system on Kubernetes (local k3d). Not at the same time as make up (RAM budget).
.PHONY: k8s-cluster-up k8s-up k8s-down k8s-status k8s-secrets k8s-smoke k8s-validate k8s-data-health k8s-pg-failover k8s-pg-failover-drill k8s-diff
k8s-cluster-up: ## S7-F2: the k3d cluster (1 server + 2 agents, zones, registry :5005); idempotent [FORCE=1: even with compose running]
	scripts/k8s/cluster-up.sh
k8s-up: ## S7-F2: ONE command: cluster, images, secrets, helmfile apply (operators, observability, data, jobs, services), smoke [ENV=ci] [SKIP_IMAGES=1]
	ENV=$(or $(ENV),local) scripts/k8s/up.sh
k8s-down: ## S7-F2: delete the cluster, its volumes and the registry
	scripts/k8s/down.sh
k8s-status: ## S7-F2: releases, pods not ready, restarts, consumer lag, memory per namespace
	scripts/k8s/status.sh
k8s-secrets: ## S7-F2: (re)write the cluster's Secrets; generated once per cluster, never printed
	scripts/k8s/secrets.sh
k8s-smoke: ## S7-F2: tenant + key via admin-api, one event, raw + 1m aggregate visible within the freshness SLO, groups, no restarts
	scripts/k8s/smoke.sh
k8s-diff: ## S7-F2: what helmfile apply would change [ENV=local]
	helmfile -f deploy/helmfile.yaml.gotmpl -e $(or $(ENV),local) --kube-context k3d-eventpulse diff
k8s-validate: ## S7-F2: helm lint + unittest, every environment through kubeconform (CRD schemas), trivy config, no secrets (no cluster needed)
	scripts/k8s/validate.sh
k8s-data-health: ## S7-F2: data plane in the cluster: topics, replication, Sentinel, ClickHouse [RESILIENCE=1: kill a broker and the PG replica]
	RESILIENCE=$(RESILIENCE) scripts/k8s/data-health.sh
k8s-pg-failover: ## S6-F2 on k8s: core Postgres failover [ARGS="status | promote [--force] | rebuild-replica"]
	scripts/k8s/pg-failover.sh $(or $(ARGS),status)
k8s-pg-failover-drill: ## S6-F2 on k8s: promote, fence, rebuild, fail back, with checks
	scripts/k8s/pg-failover.sh drill

# S7 steps 6a-6c (S7-F4): autoscaling. HPA / KEDA tests need the k3d cluster (make k8s-up); io-bound needs compose.
.PHONY: autoscaling-int autoscaling-hpa autoscaling-keda autoscaling-calibrate autoscaling-io-bound rules-partitioned-e2e
autoscaling-int: autoscaling-hpa autoscaling-keda ## S7-F4 (k3d): HPA scale-up / scale-down, KEDA lag injection, drain, audit, rule engine scale-out (~40 min)
autoscaling-hpa: ## S7-F4 (k3d): ingest-api HPA: a load step scales up (< 90 s), back down one pod a minute, no flap, zero failed requests
	pnpm --filter @eventpulse/autoscaling-tests exec vitest run --config ./vitest.config.int.ts test/hpa.int-spec.ts
autoscaling-keda: ## S7-F4 (k3d): KEDA render guard, lag injection (sink raw + processor), drain without flapping, audit, rule-engine scale-out
	pnpm --filter @eventpulse/autoscaling-tests exec vitest run --config ./vitest.config.int.ts test/keda.int-spec.ts
autoscaling-calibrate: ## S7-F4 (k3d): one ingest pod, rate stepped up: per-pod CPU vs server p99 (sets the HPA target)
	AUTOSCALING_CALIBRATE=1 pnpm --filter @eventpulse/autoscaling-tests exec vitest run --config ./vitest.config.int.ts test/hpa.int-spec.ts -t calibrate
autoscaling-io-bound: ## S7-F4 (compose: make infra-up kafka-up toxiproxy): CPU-based HPA vs an I/O-bound slowdown (Redis latency) -> docs/generated/autoscaling-io-bound.json
	scripts/autoscaling/io-bound.sh
rules-partitioned-e2e: migrate-test migrate-shards-test ## S7-F4 step 6c (compose): partition-parallel rule engine: claim CAS, golden with 1 / 3 engines, rebalance, zombie fenced
	pnpm --filter @eventpulse/rules-tests pretest:e2e >/dev/null
	pnpm --filter @eventpulse/rules-tests exec vitest run --config ./vitest.config.e2e.ts test/partitioned.e2e-spec.ts

# S7 step 7a (S7-F7): continuous integration. Every CI job (.github/workflows/ci.yml) calls one of these targets, so a
# job can be run on the laptop exactly as CI runs it.
.PHONY: lint typecheck shellcheck actionlint ci-lint ci-rules ci-charts ci-integration ci-env terraform-check images-sbom ci-gate-drill ci-local
lint: ## S7-F7: oxlint over every workspace (errors fail; warnings are reported) + lint-console
	$(OXLINT) packages services tools tests chaos apps
	$(MAKE) -s lint-console
typecheck: ## S7-F7: tsc --noEmit in every workspace project (the shared packages are built first: their .d.ts)
	pnpm --filter "./packages/*" build >/dev/null
	pnpm -r --workspace-concurrency=4 --if-present typecheck
shellcheck: ## S7-F7: shellcheck (warnings and errors) on every script: scripts/, deploy/, infra/
	shellcheck -S warning $$(find scripts deploy infra chaos -name '*.sh' -not -path '*/node_modules/*' | sort)
actionlint: ## S7-F7: the GitHub workflows (syntax, expressions, shellcheck of run: blocks) with the pinned actionlint image
	docker run --rm -v "$(CURDIR):/repo:ro" -w /repo rhysd/actionlint:1.7.7 -color
ci-lint: lint typecheck shellcheck actionlint ## S7-F7 (CI job lint): lint + typecheck + shellcheck + workflows + CONFIG.md current + chaos experiments valid (builds the services)
	pnpm --filter "./services/*" build >/dev/null
	$(MAKE) -s config-docs-check
	$(MAKE) -s chaos-validate
ci-rules: ## S7-F7 (CI job rules): generated SLO rules current, runbooks, promtool check + unit tests, Alertmanager routes
	$(MAKE) -s slo-check
	$(MAKE) -s prom-rules-check
	$(MAKE) -s alertmanager-test
ci-charts: ## S7-F7 (CI job charts): k8s-validate (lint, unittest, kubeconform x 4 envs, trivy config, secrets) + Envoy validate
	$(MAKE) -s k8s-validate
	$(MAKE) -s envoy-validate
ci-env: ## S7-F7: write the CI env files where missing (infra/compose/.env, the .env.test files); never overwrites yours
	scripts/ci/env.sh
ci-integration: ## S7-F7 (CI job integration): compose data plane + test databases, then one suite: make ci-integration SUITE=redis|postgres|lifecycle
	scripts/ci/integration.sh $(SUITE)
terraform-check: ## S7-F7 (CI job terraform): fmt, validate, tflint, terraform test (mocks), trivy config, policy, cost-control tests (Lambda, bats)
	scripts/ci/terraform-check.sh
images-sbom: ## S7-F7: SPDX SBOM of every image with syft -> .run/images/<name>.sbom.spdx.json [IMAGES=...] [TAG=sha-...]
	scripts/k8s/images-sbom.sh $(IMAGES)
ci-gate-drill: ## S7-F7 test: break each CI gate on purpose, expect the right failure [GATES="lint charts"] [IMAGES=1] [PUSH=1: draft PRs on GitHub]
	scripts/ci/gate-drill.sh $(GATES)
ci-local: ci-lint test ci-rules ci-charts terraform-check ## S7-F7: the no-infrastructure CI jobs on this machine (lint, unit, rules, charts, terraform)

# S7 step 7b (S7-F7): continuous deployment. .github/workflows/deploy.yml calls k8s-deploy; both need a cluster.
.PHONY: k8s-deploy rollback-drill
k8s-deploy: ## S7-F7: deploy VERSION (default the tree's tag), smoke, 3-min SLO bake under k6 load, helm rollback on failure [ENV=local] [PREVIOUS=sha-...] [INSTALL_PREVIOUS=1] [FORCE_FAIL=1]
	ENV=$(or $(ENV),local) VERSION=$(VERSION) PREVIOUS=$(PREVIOUS) scripts/k8s/deploy.sh
rollback-drill: ## S7-F7 test: a deliberately bad ingest-api (crashloop|notready|slow|errors|leak) deployed under load; detect + rollback times -> docs/generated/rollback-drill.json [MODE=all]
	MODE=$(or $(MODE),all) scripts/k8s/rollback-drill.sh

# S7 step 11 (S7-F11): incident tooling and postmortems (tools/incident; docs/runbooks/incident-response.md).
# Times: ISO 8601, now, or -90m / -2h / -1d (UTC). EP_KUBE_CONTEXT, PROM_URL, GRAFANA_URL + GRAFANA_AUTH optional.
.PHONY: incident-timeline incident-budget incident-actions postmortem-check
incident-timeline: ## S7-F11: the incident's timeline from alerts, k8s events, Helm, deploys, rollouts, chaos runs, notes [FROM=-2h] [TO=now] [SAVE=file] [SOURCES=alert,k8s,...]
	node tools/incident/src/cli.ts timeline --from "$(or $(FROM),-2h)" --to "$(or $(TO),now)" $(if $(SAVE),--save $(SAVE),) $(if $(SOURCES),--sources $(SOURCES),)
incident-budget: ## S7-F11: error budget consumed in a window [SLO=ingest-availability] [FROM=-2h] [TO=now]
	node tools/incident/src/cli.ts budget --slo $(or $(SLO),ingest-availability) --from "$(or $(FROM),-2h)" --to "$(or $(TO),now)"
incident-actions: ## S7-F11: a postmortem's action items as GitHub issues (dry run; CREATE=1 opens them) or CHECKLIST=1: FILE=docs/postmortems/<file>.md
	@test -n "$(FILE)" || { echo "FILE=docs/postmortems/<file>.md"; exit 2; }
	node tools/incident/src/cli.ts actions $(FILE) $(if $(filter 1,$(CREATE)),--create,) $(if $(filter 1,$(CHECKLIST)),--checklist,)
postmortem-check: ## S7-F11: every postmortem has the PRD sections; every action item an owner and a due date, and once due, a verification
	node tools/incident/src/cli.ts check

# S7 step 10 (S7-F10): the chaos experiment suite (chaos/: experiments, runner, injectors; docs/chaos-report.md).
# Kube context: EP_KUBE_CONTEXT (default k3d-eventpulse), only the contexts in CHAOS_CONTEXTS. Before a game day:
# docs/runbooks/chaos-game-day.md.
.PHONY: chaos chaos-list chaos-validate chaos-self-test chaos-revert-all chaos-note chaos-report
chaos: ## S7-F10: run one experiment: make chaos EXP=I1-pod-kill [DRY_RUN=1] (preflight, load, inject, abort, revert, record)
	@test -n "$(EXP)" || { echo "EXP=<id> (make chaos-list)"; exit 2; }
	node chaos/runner/cli.ts run $(EXP) $(if $(filter 1,$(DRY_RUN)),--dry-run,)
chaos-list: ## S7-F10: the experiments, their status and latest result
	node chaos/runner/cli.ts list
chaos-validate: ## S7-F10 (CI): every experiment file against the schema and the injectors' checks; the catalog I1-I14 complete; docs/chaos-report.md current
	node chaos/runner/cli.ts validate
	node chaos/runner/cli.ts report --check
chaos-self-test: ## S7-F10: every injector against chaos-target (ep-chaos-test), then the runner self-tests [ONLY=a,b] [NODES=1] [KEEP=1]
	NODES=$(NODES) KEEP=$(KEEP) node chaos/runner/cli.ts self-test $(if $(ONLY),--only $(ONLY),)
chaos-revert-all: ## S7-F10: undo every fault a crashed run left (the lock's reverts + anything labelled chaos.eventpulse/run)
	node chaos/runner/cli.ts revert-all
chaos-note: ## S7-F10: a note on the running experiment: make chaos-note TEXT="..." [HUMAN=1] (HUMAN=1: a human had to act)
	node chaos/runner/cli.ts note $(if $(filter 1,$(HUMAN)),--human,) "$(TEXT)"
chaos-report: ## S7-F10: regenerate docs/chaos-report.md from the experiments, chaos/results and chaos/predictions.md
	node chaos/runner/cli.ts report

# S7 step 9 (S7-F5): rolling deployment under load, proven by the audit (tools/rollout-audit). Needs a running cluster
# (make k8s-up), k6 and kubectl; results -> docs/generated/rolling-deploy.json, docs/reports/stage-7-rolling-deploy.md.
.PHONY: rollout-audit rollout-config-check rollout-audit-all
rollout-audit: ## S7-F5: a rollout under constant load, judged: 0 failed requests, 0 lost, duplicates bounded, lag back, no page [COMPONENT=ingest-api|apis|consumers|all|data] [ACTION=restart|upgrade|delete-pod|negative] [RATE=200] [RUNS=1] [VERSION=sha-...]
	COMPONENT=$(or $(COMPONENT),ingest-api) ACTION=$(or $(ACTION),restart) RATE=$(RATE) RUNS=$(RUNS) VERSION=$(VERSION) ENV=$(or $(ENV),local) node tools/rollout-audit/src/cli.ts
rollout-config-check: ## S7-F5: the settings zero downtime needs, on the rendered environments (no cluster) [ENVS="local cloud-test"] [RENDER=1]
	ENVS="$(ENVS)" RENDER=$(RENDER) VERBOSE=$(VERBOSE) node tools/rollout-audit/src/config-check-cli.ts
rollout-audit-all: ## S7-F5 (step 9.3, ~2 h on k3d): 5 x ingest-api, 3 x consumers, 3 x all, delete-pod (api, consumers), the negative control
	$(MAKE) -s rollout-audit COMPONENT=ingest-api ACTION=restart RUNS=5
	$(MAKE) -s rollout-audit COMPONENT=consumers ACTION=restart RUNS=3
	$(MAKE) -s rollout-audit COMPONENT=all ACTION=restart RUNS=3
	$(MAKE) -s rollout-audit COMPONENT=ingest-api ACTION=delete-pod
	$(MAKE) -s rollout-audit COMPONENT=consumers ACTION=delete-pod
	$(MAKE) -s rollout-audit COMPONENT=ingest-api ACTION=negative

# S7 step 8b (S7-F3): the cloud environments' lifecycle (deploy/terraform, scripts/cloud). Billed: every cloud-up
# needs its cloud-down. Order: bootstrap (once) -> envs/account (once, the budget) -> cloud-up / cloud-down per session.
.PHONY: cloud-up cloud-down cloud-leak-check cloud-cost-estimate cloud-cost-report cloud-scripts-test
cloud-up: ## S7-F3: create CLOUD_ENV (cloud-test) with a new session + expiry, kubeconfig, helmfile, smoke, hourly estimate [HOURS=8] [SKIP_DEPLOY=1] [AUTO_APPROVE=1]
	scripts/cloud/create.sh
cloud-down: ## S7-F3: cluster cleanup (PVCs, load balancers), terraform destroy, leftover volumes, leak check (fails on any leak) [CLOUD_ENV=cloud-test]
	scripts/cloud/destroy.sh
cloud-leak-check: ## S7-F3: is anything of CLOUD_ENV still billed? tagged + by name + usual leakers -> docs/generated/cost/leak-check-<session>.json
	scripts/cloud/leak-check.sh
cloud-cost-estimate: ## S7-F3: hourly cost of the applied CLOUD_ENV from AWS prices (instances, volumes, IPv4)
	scripts/cloud/cost-estimate.sh
cloud-cost-report: ## S7-F3 (Artifact 7): a session's billed cost from Cost Explorer (a day later) -> docs/reports/stage-7-cost.md [SESSION=...]
	scripts/cloud/cost-report.sh
cloud-scripts-test: ## S7-F3 test: the lifecycle scripts against a fake AWS CLI (bats) + the budget cap Lambda's unit tests
	bats scripts/cloud/tests
	cd deploy/terraform/modules/budget/lambda && python3 -B -m unittest -q test_stop_tagged

# --- Stage 9 realtime (docs/plans/stage-9-server-build-plan.md; services/realtime-gateway gw-1 :8120, gw-2 :8121, edge :8080) ---
GW       := pnpm --filter @eventpulse/realtime-gateway
RT_TESTS := pnpm --filter @eventpulse/realtime-tests
.PHONY: gw-up gw-down gw-logs gw-stats gw-image realtime-test realtime-int-test realtime-e2e realtime-fanout agg-flood ws-load-ramp ws-soak demo-seed demo demo-smoke
gw-up: ## Build and start ONE gateway instance N=1..4 (default 1: gw-1 :8120; gw-2 :8121, gw-3 :8122, gw-4 :8124) in the background; make up starts GW_INSTANCES of them
	@[ -f services/realtime-gateway/.env ] || { echo "services/realtime-gateway/.env missing (copy .env.example)"; exit 1; }
	@n=$(or $(N),1); case $$n in 1|2|3|4) ;; *) echo "N must be 1-4"; exit 1 ;; esac; \
	  if [ -f .run/realtime-gateway-$$n.pid ] && kill -0 $$(cat .run/realtime-gateway-$$n.pid) 2>/dev/null; then echo "gw-$$n already running (make gw-down N=$$n)"; exit 1; fi
	@mkdir -p .run
	$(GW) build >/dev/null
	@n=$(or $(N),1); port=$$((8119 + n)); [ $$n = 4 ] && port=8124; \
	  (cd services/realtime-gateway && { ulimit -n $$(ulimit -Hn) 2>/dev/null || true; } && PORT=$$port GW_INSTANCE_ID=gw-$$n exec node --import @eventpulse/telemetry/register --env-file=.env dist/main.js) > .run/realtime-gateway-$$n.log 2>&1 & echo $$! > .run/realtime-gateway-$$n.pid; \
	  for i in $$(seq 1 60); do curl -sf localhost:$$port/readyz >/dev/null && { echo "gw-$$n ready on :$$port (log .run/realtime-gateway-$$n.log)"; exit 0; }; sleep 1; done; echo "not ready after 60 s, see .run/realtime-gateway-$$n.log"; exit 1
gw-down: ## Stop gateway instance N (default 1) with SIGTERM: drain (grace, goaway, spread closes), exit within GW_SHUTDOWN_TIMEOUT_MS
	@n=$(or $(N),1); f=.run/realtime-gateway-$$n.pid; [ -f $$f ] || { echo "gw-$$n: not started"; exit 0; }; \
	  pid=$$(cat $$f); kill -TERM $$pid 2>/dev/null; for i in $$(seq 1 60); do kill -0 $$pid 2>/dev/null || break; sleep 0.5; done; \
	  kill -0 $$pid 2>/dev/null && { echo "still running after 30 s, SIGKILL"; kill -KILL $$pid; }; rm -f $$f; echo "gw-$$n stopped"
gw-logs: ## Follow gateway instance N's log (default 1; JSON lines)
	tail -f .run/realtime-gateway-$(or $(N),1).log
gw-stats: ## The gateway's /debug/stats (PORT=8121 for the second instance)
	@curl -s localhost:$(or $(PORT),8120)/debug/stats; echo
gw-image: ## Build the gateway container image eventpulse/realtime-gateway:dev (cloud-readiness check)
	docker build -f services/realtime-gateway/Dockerfile -t eventpulse/realtime-gateway:dev .
realtime-test: ## Unit tests: realtime protocol, ticket, gateway, test helpers
	pnpm --filter @eventpulse/realtime-protocol --filter @eventpulse/realtime-ticket --filter @eventpulse/realtime-gateway --filter @eventpulse/realtime-tests test
realtime-int-test: ## Realtime integration suites against make up (query-api, gateways :8120/:8121, the edge :8080, admin-api, Redis, Kafka; tests/realtime/test/*.int-spec.ts); writes the realtime-int report (G34-G39)
	@mkdir -p $(REPORT_TMP)
	pnpm --filter @eventpulse/kafka-config --filter @eventpulse/schema --filter @eventpulse/realtime-protocol build >/dev/null
	$(RT_TESTS) test:int $(call json_report,realtime-int); $(call stamp,realtime-int)
realtime-fanout: ## S9 step 8.4: fan-out cost of every instance reading everything (1, 2, 4 gateways on a private topic; TENANTS TYPES MINUTES INSTANCES LIVE_RPS; needs make up, ~5 min)
	pnpm --filter @eventpulse/kafka-config --filter @eventpulse/schema --filter @eventpulse/realtime-protocol build >/dev/null
	$(RT_TESTS) bench:fanout
AGG_FLOOD := pnpm --filter @eventpulse/kafka-config --filter @eventpulse/schema build >/dev/null && node --env-file-if-exists=infra/compose/.env tools/agg-flood/src/cli.ts
GW_BUILD  := $(GW) build >/dev/null
agg-flood: ## S9 step 9.1: synthetic aggregates to aggregates.synthetic (dev only): make agg-flood RATE=5000/s [SPIKE=1 (x100 60 s at 30 s)] [ARGS="--tenants 50 --duration 10m"]
	$(AGG_FLOOD) run --rate $(or $(RATE),2000/s) $(if $(filter 1,$(SPIKE)),--spike-at 30s --spike-x 100 --spike-for 60s) $(ARGS)
ws-load-ramp: ## S9 step 9.4: connections per node, k6 1k -> 5k -> 10k on one gateway (:8139, synthetic input; STEPS RAMP HOLD RATE DEFLATE=on; needs make up and k6, ~12 min)
	$(GW_BUILD) && pnpm --filter @eventpulse/kafka-config --filter @eventpulse/schema build >/dev/null && tests/ws-load/run.sh ramp
ws-soak: ## S9 step 9.4: 500 connections for 1 h at a steady rate, gateway memory trend (CONNS DURATION RATE SPIKE=1 DEFLATE=on; needs make up and k6)
	$(GW_BUILD) && pnpm --filter @eventpulse/kafka-config --filter @eventpulse/schema build >/dev/null && tests/ws-load/run.sh soak
# S9 step 10 (S9-F10): tools/demo. The audit (chaos, full) needs the packages it reads with built.
DEMO := pnpm --filter @eventpulse/kafka-config --filter @eventpulse/clickhouse --filter @eventpulse/schema --filter @eventpulse/sink-common --filter @eventpulse/windowing --filter @eventpulse/agg-queries build >/dev/null && node --env-file-if-exists=infra/compose/.env tools/demo/src/cli.ts
demo-seed: ## S9 step 10.1: demo tenants (demo-acme, demo-globex, demo-noisy, synthetic-0..2), limits, rules, webhook endpoint; keys -> .run/demo/keys.env (idempotent; NEW_KEYS=1 fresh keys; SPIKE_THRESHOLD=20000; needs make up)
	node tools/demo/src/cli.ts seed $(if $(filter 1,$(NEW_KEYS)),--new-keys) $(if $(SPIKE_THRESHOLD),--spike-threshold $(SPIKE_THRESHOLD))
demo: ## S9 step 10.3: make demo SCENARIO=steady|spike|noisy|chaos|full [CHAOS=broker|processor|gateway|clickhouse-slow] [DURATION=300s] [FLOOD=1] [SPIKE_X=100] [SHORT=1] [DRY=1] (needs make up, make demo-seed, k6)
	$(DEMO) run $(or $(SCENARIO),full) $(if $(CHAOS),--chaos $(CHAOS)) $(if $(DURATION),--duration $(DURATION)) $(if $(filter 1,$(FLOOD)),--flood) $(if $(SPIKE_X),--spike-x $(SPIKE_X)) $(if $(filter 1,$(SHORT)),--short) $(if $(filter 1,$(DRY)),--dry-run)
demo-smoke: ## S9 step 10.5: every scenario and chaos kind with 15 s phases, then /readyz of every service, no stopped containers, no toxics ([DRY=1]; ~12 min; needs make up, make toxiproxy, make demo-seed, k6)
	$(DEMO) smoke $(if $(filter 1,$(DRY)),--dry-run)
# Stage 9 dashboard (docs/plans/stage-9-dashboard-plan.md): apps/dashboard, React + Redux Toolkit + RTK Query
.PHONY: dashboard-dev dashboard-mock dashboard-build dashboard-preview dashboard-test dashboard-perf-preview dashboard-perf dashboard-soak dashboard-e2e
# Playwright (apps/dashboard/playwright.config.ts): its JSON report goes where PW_JSON_REPORT says, then stamped
DASH_PW = (cd apps/dashboard && PW_JSON_REPORT=$(REPORT_TMP)/$(1).json npx playwright test --project=$(2) $(3))
DASH := pnpm --filter @eventpulse/dashboard
dashboard-dev: ## Dashboard dev server :5173, API through the edge :8080 (VITE_GATEWAY=http://localhost:8120 VITE_QUERY=http://localhost:8050 without the edge; needs make up)
	$(DASH) dev
dashboard-mock: ## Dashboard dev server :5173 with no backend: MSW answers the HTTP API in the page (any key works)
	$(DASH) mock
dashboard-build: ## Production build -> apps/dashboard/dist (what the edge serves on /)
	$(DASH) build
dashboard-preview: dashboard-build ## Serve the production build on :4173 (the edge's dashboard upstream in compose)
	$(DASH) preview
dashboard-test: ## Dashboard unit and component tests (Vitest + React Testing Library + MSW, jsdom; no backend); writes the dashboard-unit report (G40-G42 draft)
	@mkdir -p $(REPORT_TMP)
	$(DASH) exec vitest run $(call json_report,dashboard-unit); $(call stamp,dashboard-unit)
dashboard-e2e: ## S9 dashboard end to end through the edge (Playwright, Chromium): live, SSE, gateways frozen, processor frozen, consistency, revoked key; writes the dashboard-e2e report (G40). Needs make up (AUTH_SOURCE=postgres), edge-up, dashboard-preview
	@mkdir -p $(REPORT_TMP)
	$(call DASH_PW,dashboard-e2e,e2e,); $(call stamp,dashboard-e2e)
dashboard-perf-preview: ## S9-F9: perf build (?perf=1 overlay, React profiling) served on :4173 behind the edge, in place of dashboard-preview
	$(DASH) build:perf && $(DASH) preview
dashboard-perf: ## S9-F9 spike run (Playwright, Chromium, CPU 4x then 6x; starts agg-flood); writes the dashboard-perf report (G41): needs make up, demo-seed, dashboard-perf-preview [PERF_CPU=4,6] [PERF_TARGET=mock DASHBOARD_URL=http://localhost:5173]
	@mkdir -p $(REPORT_TMP)
	$(call DASH_PW,dashboard-perf,perf,e2e/perf.spec.ts); $(call stamp,dashboard-perf)
dashboard-soak: ## S9-F9 1 h soak, heap after GC every 30 s, fails on a growth trend; writes the dashboard-soak report (G42) (needs what dashboard-perf needs) [SOAK_MIN=60] [SOAK_MAX_MB_PER_H=5]
	@mkdir -p $(REPORT_TMP)
	$(call DASH_PW,dashboard-soak,perf,e2e/soak.spec.ts); $(call stamp,dashboard-soak)

realtime-e2e: ## Realtime end-to-end suites against the running pipeline (make up; tests/realtime/test/*.e2e-spec.ts); writes the realtime-e2e report (G37, G39)
	@mkdir -p $(REPORT_TMP)
	pnpm --filter @eventpulse/kafka-config --filter @eventpulse/schema --filter @eventpulse/realtime-protocol build >/dev/null
	$(RT_TESTS) test:e2e $(call json_report,realtime-e2e); $(call stamp,realtime-e2e)

# --- Schemas (S3-F7: schemas/, tools/schema-check, Schema Registry on :8081) ---
.PHONY: schemas schema-check schema-check-against schema-fixtures
schemas: ## Register every schema version in order (idempotent deploy step; services never register at runtime)
	node tools/schema-check/src/cli.ts register
schema-check: ## Whole history of every subject under its level, on throw-away subjects (what CI runs)
	node tools/schema-check/src/cli.ts check
schema-check-against: ## Newest local version vs the REAL subject on the running registry
	node tools/schema-check/src/cli.ts check --against
schema-fixtures: ## Incompatible fixtures must be rejected, compatible ones accepted (also shows BACKWARD's verdict)
	node tools/schema-check/src/cli.ts fixtures

# --- DLQ triage and replay (S3-F6: tools/dlq-replay, docs/runbooks/dlq-triage-and-replay.md) ---
.PHONY: dlq-stats dlq-replay
dlq-stats: ## Unreplayed dead letters by class, code, tenant, failed topic and age (start of triage)
	node tools/dlq-replay/src/cli.ts stats
dlq-replay: ## DLQ tool: make dlq-replay ARGS="replay --error-class PERMANENT_DB" (dry run unless ARGS has --execute)
	node tools/dlq-replay/src/cli.ts $(or $(ARGS),--help)

# --- Tenant config and outbox (S3-F4: services/admin-api, services/outbox-relay, docs/runbooks/outbox-stuck.md) ---
.PHONY: seed-tenants admin-start admin-test-int relay-start outbox sink-ch-start sink-ch-stats proc-start proc-stats processor-backfill processor-checkpoints processor-reset query-start freshness
seed-tenants: ## Insert the tenants of ingest-api's API_KEYS into `tenants` (idempotent)
	scripts/seed-tenants.sh
admin-start: ## admin-api on :8020 (services/admin-api/.env), foreground
	$(ADMIN) start:prod
admin-test-int: migrate-test ## admin-api integration tests (S5-F6): every write = one transaction + outbox row, against the Postgres test database
	$(ADMIN) build >/dev/null
	$(ADMIN) test:integration
relay-start: ## outbox-relay on :8021 (services/outbox-relay/.env), foreground; a 2nd one: PORT=8022 stands by
	$(RELAY) start:prod
proc-start: ## processor (Path B) on :8040 (services/processor/.env), foreground
	$(PROC) start:prod
proc-stats: ## processor state per partition: entries, bytes estimate, events, position, dead letters, lag
	@curl -sf localhost:8040/debug/stats | node -e 'let s="";process.stdin.on("data",d=>s+=d).on("end",()=>{const j=JSON.parse(s);console.log(JSON.stringify({id:j.processorId,assigned:j.assigned,partitions:j.partitions,lag:j.lag},null,2))})' || echo "processor not reachable on :8040"
query-start: ## query-api (S4-F8) on :8050 (services/query-api/.env), foreground
	$(QAPI) start:prod
freshness: ## The freshness prober's latest p50 / p99 per path (query-api :8050, KEY=<any API key>)
	@curl -sf -H "authorization: Bearer $(KEY)" localhost:8050/v1/freshness | node -e 'let s="";process.stdin.on("data",d=>s+=d).on("end",()=>{const j=JSON.parse(s);console.log(JSON.stringify({rounds:j.rounds,last_error:j.last_error,paths:j.paths},null,2))})' || echo "query-api not reachable on :8050 (or KEY missing / invalid)"
processor-checkpoints: ## The processor's checkpoints per partition (id, offset, watermark, owner, age, size) [ARGS="--processor-id X --json"]
	node tools/processor-reset/src/cli.ts inspect $(ARGS)
processor-reset: ## Delete the processor's checkpoints (STOP IT FIRST): the next start rebuilds from PROCESSOR_START [ARGS=--force]
	node tools/processor-reset/src/cli.ts reset $(ARGS)
processor-backfill: ## Reprocess Path B windows starting in [FROM, TO) next to the live processor (docs/runbooks/backfill.md): make processor-backfill FROM=2026-11-28T10:00 TO=2026-11-28T11:00 [ARGS=--dry-run]
	@test -n "$(FROM)" -a -n "$(TO)" || { echo 'usage: make processor-backfill FROM=iso TO=iso [ARGS="--force|--dry-run"]'; exit 64; }
	@pnpm --filter @eventpulse/processor --filter @eventpulse/kafka-config build >/dev/null
	node tools/processor-reset/src/cli.ts backfill --from '$(FROM)' --to '$(TO)' $(ARGS)
sink-ch-start: ## sink-clickhouse on :8030 (services/sink-clickhouse/.env), foreground
	$(CHSINK) start:prod
sink-ch-stats: ## sink-clickhouse buffers, last token, errors, dedup hits, lag (from its /debug/stats)
	@curl -sf 'localhost:8030/debug/stats?fresh=1' | node -e 'let s="";process.stdin.on("data",d=>s+=d).on("end",()=>{const j=JSON.parse(s);console.log(JSON.stringify({raw:j.raw,dedup:j.dedup,lag:j.lag,clickhouse_up:j.clickhouse_up},null,2))})' || echo "sink-clickhouse not reachable on :8030"
outbox: ## Outbox backlog, oldest unpublished age, relay leader (from the relay's /debug/stats)
	@curl -sf localhost:8021/debug/stats | node -e 'let s="";process.stdin.on("data",d=>s+=d).on("end",()=>{const j=JSON.parse(s);console.log(JSON.stringify({leader:j.is_leader,backlog:j.backlog,published:j.relay.published,republished:j.relay.republished,failed_cycles:j.relay.failedCycles,last_error:j.relay.lastError},null,2))})' || echo "outbox-relay not reachable on :8021"

# --- Build and run single services ---
.PHONY: build api-start api-start-pinned api-multi api-multi-stop
build: ## Build the shared packages and the services
	$(API) build && $(ADMIN) build && $(RELAY) build && $(CHSINK) build && $(PROC) build && $(QAPI) build
api-start: ## ingest-api on :8000 (services/ingest-api/.env), foreground
	$(API) start:prod
api-start-pinned: ## Same, pinned with taskset to SERVER_CPUS (default 0,6)
	$(API) start:pinned
N ?= 3
api-multi: ## S5-F1: N ingest-api nodes (default 3) on :8000.. in the background, sharing the Redis buckets; logs .run/api-multi/; make api-multi-stop
	@mkdir -p .run/api-multi
	@for i in $$(seq 0 $$(($(N) - 1))); do port=$$((8000 + i)); \
	  (cd services/ingest-api && PORT=$$port nohup node --env-file=.env dist/main.js > ../../.run/api-multi/$$port.log 2>&1 & echo $$! > ../../.run/api-multi/$$port.pid); \
	  echo "ingest-api :$$port pid $$(cat .run/api-multi/$$port.pid), log .run/api-multi/$$port.log"; done
	@echo "no load balancer: clients round-robin over http://localhost:8000 .. :$$((8000 + $(N) - 1))"
api-multi-stop: ## Stop the nodes started by api-multi (SIGTERM, graceful drain)
	@for f in .run/api-multi/*.pid; do [ -f "$$f" ] || continue; kill -TERM $$(cat $$f) 2>/dev/null && echo "stopped $$(basename $$f .pid)"; done; true

# --- Tests ---
.PHONY: test test-e2e test-e2e-ch stream stream-test stream-e2e correctness crash-matrix test-all guarantees stage5-unit
test: ## Unit tests of every package, service, tool and the correctness suite (no infrastructure)
	pnpm --filter "./packages/*" build >/dev/null
	pnpm $(UNIT_PACKAGES) --workspace-concurrency=1 test
test-e2e: toxiproxy migrate-test ch-migrate-test ## Service e2e suites (Kafka + test databases): ingest-api, sink-clickhouse, query-api; writes their test reports
	@mkdir -p $(REPORT_TMP)
	$(API) test:e2e $(call json_report,ingest-api-e2e); $(call stamp,ingest-api-e2e)
	$(CHSINK) test:e2e $(call json_report,sink-clickhouse-e2e); $(call stamp,sink-clickhouse-e2e)
	$(QAPI) test:e2e $(call json_report,query-api-e2e); $(call stamp,query-api-e2e)
test-e2e-query: migrate-test ch-migrate-test ## Only the query-api e2e suite (S4-F8: scoping, row policy, correctness, pagination); writes its report
	@mkdir -p $(REPORT_TMP)
	$(QAPI) test:e2e $(call json_report,query-api-e2e); $(call stamp,query-api-e2e)
test-e2e-ch: toxiproxy migrate-test ch-migrate-test ## Only the sink-clickhouse e2e suite (S4-F1, G2 storage keys); writes its test report
	@mkdir -p $(REPORT_TMP)
	$(CHSINK) test:e2e $(call json_report,sink-clickhouse-e2e); $(call stamp,sink-clickhouse-e2e)
stream-test: ## Stream unit + property tests (tests/stream: golden through the engine, bounded-disorder property; G11, G13); writes the stream-unit report
	@mkdir -p $(REPORT_TMP)
	$(STREAM) test $(call json_report,stream-unit); $(call stamp,stream-unit)
stream-e2e: migrate-test ch-migrate-test ## Stream e2e (golden, late, emission, duplicates, replay, recovery, atomicity, freshness; G11-G18; S6-F7 golden with salting K=1..16, ordering) + the processor's checkpoint integration tests; writes stream-e2e, processor-int, then embeds the freshness numbers
	@mkdir -p $(REPORT_TMP)
	$(PROC) test:integration $(call json_report,processor-int); $(call stamp,processor-int)
	$(STREAM) test:e2e $(call json_report,stream-e2e); $(call stamp,stream-e2e)
	$(GCHECK) embed-freshness
stream: stream-e2e ## Alias of stream-e2e
correctness: toxiproxy migrate-test ch-migrate-test ## Correctness suite (crash matrix, replay, retry, DLQ replay, outbox, time, G1/G4): regenerates the matrix + report
	@mkdir -p $(REPORT_TMP)
	$(CORRECTNESS) test:e2e $(call json_report,correctness); $(call stamp,correctness)
crash-matrix: toxiproxy migrate-test ch-migrate-test ## Only the crash matrix; one point: make crash-matrix ONLY=raw-sink:after-insert-before-commit
	$(if $(ONLY),CRASH_MATRIX_ONLY=$(ONLY)) $(CORRECTNESS) crash-matrix
stage5-unit: ## Stage 5 unit tables that prove guarantees (G19 limiter properties, G21 policies, G24 SSRF ranges); writes ratelimit-unit, ssrf-guard-unit
	@mkdir -p $(REPORT_TMP)
	pnpm --filter @eventpulse/ratelimit --filter @eventpulse/ssrf-guard build >/dev/null
	pnpm --filter @eventpulse/ratelimit test $(call json_report,ratelimit-unit); $(call stamp,ratelimit-unit)
	pnpm --filter @eventpulse/ssrf-guard test $(call json_report,ssrf-guard-unit); $(call stamp,ssrf-guard-unit)
test-all: test stream-test stage5-unit test-e2e stream-e2e correctness ## Everything above, in order (Stage 5: + rules-e2e, isolation-e2e SHORT=1; Stage 6: + sharding-int, migration-int, skew-int, prom-rules-test), then guarantees (Stage 7: + lifecycle-e2e, config-docs-check, lint-console, observability-int, metrics-lint; Stage 9: + realtime-test, dashboard-test, realtime-int-test, realtime-e2e, envoy-validate)
	$(MAKE) rules-e2e
	$(MAKE) isolation-e2e SHORT=1
	$(MAKE) sharding-int
	$(MAKE) migration-int
	$(MAKE) skew-int
	$(MAKE) prom-rules-test
	$(MAKE) lifecycle-e2e
	$(MAKE) config-docs-check
	$(MAKE) lint-console
	$(MAKE) observability-int
	$(MAKE) metrics-lint
	$(MAKE) realtime-test
	$(MAKE) dashboard-test
	$(MAKE) realtime-int-test
	$(MAKE) realtime-e2e
	$(MAKE) envoy-validate
	$(MAKE) guarantees
guarantees: ## Every claim of docs/delivery-guarantees.md proved by a passing, current test; crash matrix complete; no Postgres events outside the archive (what CI runs)
	pnpm --filter @eventpulse/fault-injector build >/dev/null
	scripts/check-no-pg-events.sh
	$(GCHECK) check
