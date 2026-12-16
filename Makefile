# EventPulse: one entry point for the current pipeline (Stage 4: Stream Processing and Analytics, in progress).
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
UNIT_PACKAGES := --filter "./packages/*" --filter "./services/*" --filter "./tools/*" --filter "./tests/*"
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
up: ## Whole pipeline: containers (ClickHouse too), topics, migrations, schemas, tenants, build, ingest-api, admin-api, outbox-relay, sink-clickhouse, processor, query-api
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
infra-up: ## All core containers: runtime (Postgres, Redis, ClickHouse) + monitoring + test tooling (then make toxiproxy)
	$(COMPOSE_CORE) up -d
infra-down: ## Stop and remove the core containers (data volumes are kept)
	$(COMPOSE_CORE) down
runtime-up: ## Only the runtime group: Postgres, Redis, ClickHouse (docker-compose.runtime.yml)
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
toxiproxy: ## Create the Toxiproxy proxies if missing: "pg" (:15434), "redis" (:16379), "registry" (:18081), "ch" (:18123)
	$(call toxi_proxy,pg,15434,postgres:5432)
	$(call toxi_proxy,redis,16379,redis:6379)
	$(call toxi_proxy,registry,18081,host.docker.internal:8081)
	$(call toxi_proxy,ch,18123,clickhouse:8123)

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
# --- Experiment W1: Postgres vs ClickHouse at scale (loadtests/k6/stage-4/W1/README.md) ---
.PHONY: w1-up w1-run w1-dry w1-chart w1-drop
w1-up: ## W1: start pg-bench (Postgres with ClickHouse's CPU / memory limits, compose profile w1)
	COMPOSE_IGNORE_ORPHANS=true $(COMPOSE_RUNTIME) --profile w1 up -d --force-recreate --wait pg-bench
w1-dry: ## W1: print the plan, disk and time estimate (changes nothing)
	DRY_RUN=1 loadtests/k6/stage-4/W1/run.sh
w1-run: ## W1: load + measure every size (asks for sudo once for cold runs; stop the pipeline first). Env: see run.sh
	@pnpm --filter @eventpulse/clickhouse build >/dev/null
	loadtests/k6/stage-4/W1/run.sh
w1-chart: ## W1: charts of a result: make w1-chart NAME=w1-20261202-1300 -> results/NAME/charts/
	@test -n "$(NAME)" || { echo 'usage: make w1-chart NAME=<results name>'; exit 64; }
	@S=loadtests/k6/stage-4/W1/results/$(NAME)/summary.tsv; \
	for m in warm cold; do python3 loadtests/k6/analyze.py chart $$S --where mode=$$m --log --y p50_ms --y p95_ms --y read_rows --y read_bytes --y os_read_bytes --y memory_bytes; done
w1-drop: ## W1: DESTRUCTIVE: drop eventpulse_w1 (ClickHouse) and pg-bench with its volume (asks first; results stay)
	@read -r -p "Delete the W1 data (ClickHouse eventpulse_w1 + the pg-bench container and volume)? Type yes: " a && [ "$$a" = yes ] || { echo aborted; exit 1; }
	@$(CH_EXEC) 'clickhouse-client --user "$$CLICKHOUSE_USER" --password "$$CLICKHOUSE_PASSWORD" -q "DROP DATABASE IF EXISTS eventpulse_w1"'
	$(COMPOSE_RUNTIME) --profile w1 rm -sf pg-bench
	-docker volume rm eventpulse-w1-pg-data
# --- Experiment W2: crash the processor mid-window (loadtests/k6/stage-4/W2/README.md) ---
.PHONY: w2-dry w2-run w2-chart
w2-dry: ## W2: print the plan and the time estimate (changes nothing)
	DRY_RUN=1 loadtests/k6/stage-4/W2/run.sh
w2-run: ## W2: baseline + every crash point + the checkpoint interval sweep (test databases, throw-away topics). Env: see run.sh
	loadtests/k6/stage-4/W2/run.sh
w2-chart: ## W2: charts of a result: make w2-chart NAME=w2-20261216-1300 -> results/NAME/charts/
	@test -n "$(NAME)" || { echo 'usage: make w2-chart NAME=<results name>'; exit 64; }
	@S=loadtests/k6/stage-4/W2/results/$(NAME)/summary.tsv; \
	python3 loadtests/k6/analyze.py chart $$S --where phase=sweep --x interval_ms --series '' --facet '' --y replayed --y recovery_ms --y crash_to_caught_up_ms --y dup_emissions --y ckpt_bytes_per_s --y ckpt_busy_pct --y cpu_pct; \
	python3 loadtests/k6/analyze.py chart $$S --where phase=point --x scenario --series '' --facet '' --y replayed --y recovery_ms --y dup_emissions
# --- Experiment W3: late events (loadtests/k6/stage-4/W3/README.md) ---
.PHONY: w3-dry w3-run w3-chart
w3-dry: ## W3: print the plan and the time estimate (changes nothing)
	DRY_RUN=1 loadtests/k6/stage-4/W3/run.sh
w3-run: ## W3: one run per late-event delay (0 5s 1m 5m 1h) x 3, Path A vs Path B vs reference (test databases). Env: see run.sh
	loadtests/k6/stage-4/W3/run.sh
w3-chart: ## W3: charts of a result: make w3-chart NAME=w3-20261216-1300 -> results/NAME/charts/
	@test -n "$(NAME)" || { echo 'usage: make w3-chart NAME=<results name>'; exit 64; }
	@S=loadtests/k6/stage-4/W3/results/$(NAME)/summary.tsv; \
	python3 loadtests/k6/analyze.py chart $$S --x delay --series '' --facet '' --y late_accepted --y late_side_output --y late_update --y side_output --y ab_cnt_1m --y ab_cnt_1h --y ab_cnt_5m --y agg_records
# --- Experiment W4: idle and skewed partitions (loadtests/k6/stage-4/W4/README.md) ---
.PHONY: w4-dry w4-run w4-chart
w4-dry: ## W4: print the plan and the time estimate (changes nothing)
	DRY_RUN=1 loadtests/k6/stage-4/W4/run.sh
w4-run: ## W4: idle partition (detection off / 30 s / 5 s) + skewed tenant (uniform / 80 %) x 2 rates, x 3 (test databases). Env: see run.sh
	loadtests/k6/stage-4/W4/run.sh
w4-chart: ## W4: charts of a result: make w4-chart NAME=w4-20261216-1300 -> results/NAME/charts/
	@test -n "$(NAME)" || { echo 'usage: make w4-chart NAME=<results name>'; exit 64; }
	@S=loadtests/k6/stage-4/W4/results/$(NAME)/summary.tsv; \
	python3 loadtests/k6/analyze.py chart $$S --where phase=idle --x variant --series '' --facet '' --y stuck_s --y max_spread_s --y max_open_1m --y max_state_entries --y max_dedup_entries --y max_rss_mb --y max_finals_per_s --y late_after_idle --y rb_cnt_1m; \
	python3 loadtests/k6/analyze.py chart $$S --where phase=skew --x rate --series variant --facet '' --y top_share --y top_busy_share --y top_max_lag --y other_max_lag --y drain_s --y max_spread_s --y cpu_pct
# --- Experiment W5: cardinality explosion (loadtests/k6/stage-4/W5/README.md) ---
.PHONY: w5-dry w5-run w5-chart w5-drop
w5-dry: ## W5: print the plan and the time estimate (changes nothing)
	DRY_RUN=1 loadtests/k6/stage-4/W5/run.sh
w5-run: ## W5: processor at 100 .. 1M types (with / without the key bound) x 3, then ClickHouse LowCardinality / String / hour key at 20 .. 10M types x 3. Env: see run.sh
	loadtests/k6/stage-4/W5/run.sh
w5-chart: ## W5: charts of a result: make w5-chart NAME=w5-20261216-1300 -> results/NAME/charts/
	@test -n "$(NAME)" || { echo 'usage: make w5-chart NAME=<results name>'; exit 64; }
	@D=loadtests/k6/stage-4/W5/results/$(NAME); \
	if [ -f $$D/summary.tsv ]; then python3 loadtests/k6/analyze.py chart $$D/summary.tsv --x level --series '' --facet '' --y max_state_entries --y max_state_mb_est --y max_rss_mb --y max_heap_mb --y max_ckpt_mb --y ckpt_avg_ms --y emits_per_event --y max_lag --y side_state_limit --y rb_pct_1m --y rb_pct_5m --y cpu_pct; fi; \
	if [ -f $$D/ch_summary.tsv ]; then python3 loadtests/k6/analyze.py chart $$D/ch_summary.tsv --x card --series variant --facet query --log --y p50_ms --y read_rows --y memory_bytes; fi; \
	if [ -f $$D/ch_tables.tsv ]; then python3 loadtests/k6/analyze.py chart $$D/ch_tables.tsv --x card --series variant --facet '' --log --y bytes_on_disk --y type_bytes --y insert_ms --y insert_mem_bytes --y merges --y merge_ms --y merge_peak_mem_bytes; fi
w5-drop: ## W5: DESTRUCTIVE: drop the ClickHouse database eventpulse_w5 (asks first; results stay)
	@read -r -p "Drop the ClickHouse database eventpulse_w5? Type yes: " a && [ "$$a" = yes ] || { echo aborted; exit 1; }
	@$(CH_EXEC) 'clickhouse-client --user "$$CLICKHOUSE_USER" --password "$$CLICKHOUSE_PASSWORD" -q "DROP DATABASE IF EXISTS eventpulse_w5"'
# --- Experiment W6: tiny inserts and too many parts (loadtests/k6/stage-4/W6/README.md) ---
.PHONY: w6-dry w6-run w6-chart
w6-dry: ## W6: print the plan and the time estimate (changes nothing)
	DRY_RUN=1 loadtests/k6/stage-4/W6/run.sh
w6-run: ## W6: the sink at 1 .. 100k rows per insert, 100 ms .. 30 s flush, async insert, plus a concurrent 1-row insert burst, x 3 (test database). Env: see run.sh
	loadtests/k6/stage-4/W6/run.sh
w6-chart: ## W6: charts of a result: make w6-chart NAME=w6-20261216-1600 -> results/NAME/charts/
	@test -n "$(NAME)" || { echo 'usage: make w6-chart NAME=<results name>'; exit 64; }
	@S=loadtests/k6/stage-4/W6/results/$(NAME)/summary.tsv; \
	python3 loadtests/k6/analyze.py chart $$S --where phase=sink --x cell --series '' --facet '' --log --y stored_pct --y inserts_per_s --y rows_per_insert --y insert_p99_ms --y fresh_p99_s --y max_active_parts --y parts_created --y merges --y query_p50_ms --y end_lag; \
	python3 loadtests/k6/analyze.py chart $$S --where phase=burst --x cell --series '' --facet '' --log --y inserts_per_s --y insert_p99_ms --y max_active_parts --y max_parts_partition --y parts_created --y delayed_inserts --y too_many_parts --y errors --y query_p50_ms
# --- Experiment W7: bad ordering key (loadtests/k6/stage-4/W7/README.md) ---
.PHONY: w7-dry w7-run w7-chart w7-drop
w7-dry: ## W7: print the plan and the time estimate (changes nothing)
	DRY_RUN=1 loadtests/k6/stage-4/W7/run.sh
w7-run: ## W7: 4 table variants (current key / + minmax index / + projection / hour-first key) x 4 queries x 3, 50M rows (ClickHouse eventpulse_w7). Env: see run.sh
	loadtests/k6/stage-4/W7/run.sh
w7-chart: ## W7: charts of a result: make w7-chart NAME=w7-20261216-1700 -> results/NAME/charts/
	@test -n "$(NAME)" || { echo 'usage: make w7-chart NAME=<results name>'; exit 64; }
	@D=loadtests/k6/stage-4/W7/results/$(NAME); \
	python3 loadtests/k6/analyze.py chart $$D/summary.tsv --x variant --series '' --facet query --log --y p50_ms --y read_rows --y selected_marks --y memory_bytes; \
	python3 loadtests/k6/analyze.py chart $$D/tables.tsv --x variant --series '' --facet '' --y bytes_on_disk --y projection_bytes --y insert_ms --y merge_ms
w7-drop: ## W7: DESTRUCTIVE: drop the ClickHouse database eventpulse_w7 (asks first; results stay)
	@read -r -p "Drop the ClickHouse database eventpulse_w7? Type yes: " a && [ "$$a" = yes ] || { echo aborted; exit 1; }
	@$(CH_EXEC) 'clickhouse-client --user "$$CLICKHOUSE_USER" --password "$$CLICKHOUSE_PASSWORD" -q "DROP DATABASE IF EXISTS eventpulse_w7"'
# --- Experiment W8: duplicates in ClickHouse (loadtests/k6/stage-4/W8/README.md) ---
.PHONY: w8-dry w8-run w8-chart w8-drop
w8-dry: ## W8: print the plan and the time estimate (changes nothing)
	DRY_RUN=1 loadtests/k6/stage-4/W8/run.sh
w8-run: ## W8: re-insert scenarios x table variants (ClickHouse eventpulse_w8), FINAL cost on 20M rows, Path B with PROCESSOR_DEDUP on/off, x 3. Env: see run.sh
	loadtests/k6/stage-4/W8/run.sh
w8-chart: ## W8: charts of a result: make w8-chart NAME=w8-20261216-1800 -> results/NAME/charts/
	@test -n "$(NAME)" || { echo 'usage: make w8-chart NAME=<results name>'; exit 64; }
	@D=loadtests/k6/stage-4/W8/results/$(NAME); \
	if [ -f $$D/scn.tsv ]; then python3 loadtests/k6/analyze.py chart $$D/scn.tsv --x scenario --series variant --facet '' --y rows --y rows_final --y patha_cnt --y rows_merged --y dup_blocks_dropped; fi; \
	if [ -f $$D/final.tsv ]; then python3 loadtests/k6/analyze.py chart $$D/final.tsv --x query --series state --facet '' --log --y p50_ms --y read_rows --y memory_bytes; fi; \
	if [ -f $$D/summary.tsv ]; then python3 loadtests/k6/analyze.py chart $$D/summary.tsv --x dedup --series '' --facet '' --y a_minus_ref_1m --y b_minus_ref_1m --y b_minus_ref_5m --y proc_duplicates_skipped; fi
w8-drop: ## W8: DESTRUCTIVE: drop the ClickHouse database eventpulse_w8 (asks first; results stay)
	@read -r -p "Drop the ClickHouse database eventpulse_w8? Type yes: " a && [ "$$a" = yes ] || { echo aborted; exit 1; }
	@$(CH_EXEC) 'clickhouse-client --user "$$CLICKHOUSE_USER" --password "$$CLICKHOUSE_PASSWORD" -q "DROP DATABASE IF EXISTS eventpulse_w8"'
# --- Experiment W9: ClickHouse slow or down (loadtests/k6/stage-4/W9/README.md) ---
.PHONY: w9-dry w9-run w9-chart
w9-dry: ## W9: print the plan and the time estimate (changes nothing)
	DRY_RUN=1 loadtests/k6/stage-4/W9/run.sh
w9-run: ## W9: pipeline with ClickHouse faults (none slow bw cut ackloss cpu kill) x 3; kills/restarts ep-clickhouse. Env: see run.sh
	loadtests/k6/stage-4/W9/run.sh
w9-chart: ## W9: charts of a result: make w9-chart NAME=w9-20261216-1900 -> results/NAME/charts/
	@test -n "$(NAME)" || { echo 'usage: make w9-chart NAME=<results name>'; exit 64; }
	@D=loadtests/k6/stage-4/W9/results/$(NAME); \
	python3 loadtests/k6/analyze.py chart $$D/summary.tsv --x fault --series '' --facet '' --y max_lag --y first_insert_s --y drain_s --y sink_drain_after_stream_s; \
	python3 loadtests/k6/analyze.py chart $$D/summary.tsv --x fault --series '' --facet '' --y produce_rate_fault --y send_p99_ms_fault --y proc_rate_fault --y sink_rate_fault; \
	python3 loadtests/k6/analyze.py chart $$D/summary.tsv --x fault --series '' --facet '' --y retries --y token_hits --y dup_rows --y missing_offsets
# --- Experiment W10: partition granularity (loadtests/k6/stage-4/W10/README.md) ---
.PHONY: w10-dry w10-run w10-chart w10-drop
w10-dry: ## W10: print the plan and the time estimate (changes nothing)
	DRY_RUN=1 loadtests/k6/stage-4/W10/run.sh
w10-run: ## W10: hour / day / month partitions x 3: base load, late-data inserts, queries, dropping a day (ClickHouse eventpulse_w10). Env: see run.sh
	loadtests/k6/stage-4/W10/run.sh
w10-chart: ## W10: charts of a result: make w10-chart NAME=w10-20261216-2000 -> results/NAME/charts/
	@test -n "$(NAME)" || { echo 'usage: make w10-chart NAME=<results name>'; exit 64; }
	@D=loadtests/k6/stage-4/W10/results/$(NAME); \
	python3 loadtests/k6/analyze.py chart $$D/summary.tsv --x variant --series state --facet query --log --y p50_ms --y read_rows --y selected_parts; \
	python3 loadtests/k6/analyze.py chart $$D/live.tsv --x variant --series '' --facet '' --log --y parts_per_insert --y peak_parts --y insert_p99_ms --y merged_rows --y settle_s; \
	python3 loadtests/k6/analyze.py chart $$D/lifecycle.tsv --x variant --series '' --facet '' --log --y drop_ms --y mutated_written_bytes
w10-drop: ## W10: DESTRUCTIVE: drop the ClickHouse database eventpulse_w10 (asks first; results stay)
	@read -r -p "Drop the ClickHouse database eventpulse_w10? Type yes: " a && [ "$$a" = yes ] || { echo aborted; exit 1; }
	@$(CH_EXEC) 'clickhouse-client --user "$$CLICKHOUSE_USER" --password "$$CLICKHOUSE_PASSWORD" -q "DROP DATABASE IF EXISTS eventpulse_w10"'
# --- Experiment W11: time pitfalls (loadtests/k6/stage-4/W11/README.md) ---
.PHONY: w11-dry w11-run w11-chart
w11-dry: ## W11: print the plan (changes nothing)
	DRY_RUN=1 loadtests/k6/stage-4/W11/run.sh
w11-run: ## W11: boundary / DST / local-zone events through the pipeline x 3, window checks and time pitfalls. Env: see run.sh
	loadtests/k6/stage-4/W11/run.sh
w11-chart: ## W11: charts of a result: make w11-chart NAME=w11-20261216-2100 -> results/NAME/charts/
	@test -n "$(NAME)" || { echo 'usage: make w11-chart NAME=<results name>'; exit 64; }
	@D=loadtests/k6/stage-4/W11/results/$(NAME); \
	python3 loadtests/k6/analyze.py chart $$D/naive.tsv --x case --series '' --facet '' --y wrong_1h --y wrong_utc_day; \
	python3 loadtests/k6/analyze.py chart $$D/localday.tsv --x case --series '' --facet '' --where run=1 --y true_events --y utc_hours_in_day --y misattributed --y labels_two_utc_hours
# --- Experiment W12: backfill and reprocessing (loadtests/k6/stage-4/W12/README.md) ---
.PHONY: w12-dry w12-run w12-chart
w12-dry: ## W12: print the plan (changes nothing)
	DRY_RUN=1 loadtests/k6/stage-4/W12/run.sh
w12-run: ## W12: a day replayed by processor backfill and by a raw replay, idempotent vs additive designs, live traffic alongside, x 3. Env: see run.sh
	loadtests/k6/stage-4/W12/run.sh
w12-chart: ## W12: charts of a result: make w12-chart NAME=w12-20261216-2200 -> results/NAME/charts/
	@test -n "$(NAME)" || { echo 'usage: make w12-chart NAME=<results name>'; exit 64; }
	@D=loadtests/k6/stage-4/W12/results/$(NAME); \
	python3 loadtests/k6/analyze.py chart $$D/summary.tsv --x rep --series '' --facet '' --y ref_day --y b_day_after_backfill --y add_day_after_backfill --y a_day_after_replay --y raw_rows_day; \
	python3 loadtests/k6/analyze.py chart $$D/summary.tsv --x rep --series '' --facet '' --y backfill_s --y raw_replay_s --y live_fresh_s_base --y live_fresh_s_backfill --y live_proc_lag_max_backfill
# --- Experiment W13: custom vs Kafka Streams (loadtests/k6/stage-4/W13/README.md) ---
.PHONY: w13-dry w13-run w13-chart
w13-dry: ## W13: print the plan (changes nothing)
	DRY_RUN=1 loadtests/k6/stage-4/W13/run.sh
w13-run: ## W13: the 1m tumbling aggregate in the custom processor vs Kafka Streams (alos, eos): throughput, crash, restore, LOC, x 3. Env: see run.sh
	loadtests/k6/stage-4/W13/run.sh
w13-chart: ## W13: charts of a result: make w13-chart NAME=w13-20261216-2200 -> results/NAME/charts/
	@test -n "$(NAME)" || { echo 'usage: make w13-chart NAME=<results name>'; exit 64; }
	@D=loadtests/k6/stage-4/W13/results/$(NAME); \
	python3 loadtests/k6/analyze.py chart $$D/summary.tsv --x engine --series '' --facet '' --y eps --y e2e_s --y cpu_ms_per_1k --y rss_mb_peak; \
	python3 loadtests/k6/analyze.py chart $$D/summary.tsv --x engine --series '' --facet '' --y restart_ready_s --y crash_drain_s --y restore_ready_s --y dup_records_b --y dropped_a

path-a-backfill: ## One-off: copy events_raw rows older than the Path A views into their targets (refuses a 2nd run)
	@pnpm --filter @eventpulse/clickhouse --filter @eventpulse/windowing --filter @eventpulse/agg-queries build >/dev/null
	$(CH_ENV) tools/agg-compare/src/cli.ts backfill-path-a

# --- Database (db/migrations, through tools/pg-migrate; DATABASE_URL of services/sink-clickhouse/.env[.test]) ---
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
.PHONY: seed-tenants admin-start relay-start outbox sink-ch-start sink-ch-stats proc-start proc-stats processor-backfill processor-checkpoints processor-reset query-start freshness
seed-tenants: ## Insert the tenants of ingest-api's API_KEYS into `tenants` (idempotent)
	scripts/seed-tenants.sh
admin-start: ## admin-api on :8020 (services/admin-api/.env), foreground
	$(ADMIN) start:prod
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
.PHONY: build api-start api-start-pinned
build: ## Build the shared packages and the services
	$(API) build && $(ADMIN) build && $(RELAY) build && $(CHSINK) build && $(PROC) build && $(QAPI) build
api-start: ## ingest-api on :8000 (services/ingest-api/.env), foreground
	$(API) start:prod
api-start-pinned: ## Same, pinned with taskset to SERVER_CPUS (default 0,6)
	$(API) start:pinned

# --- Tests ---
.PHONY: test test-e2e test-e2e-ch stream stream-test stream-e2e correctness crash-matrix test-all guarantees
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
stream-e2e: migrate-test ch-migrate-test ## Stream e2e (golden, late, emission, duplicates, replay, recovery, atomicity, freshness; G11-G18) + the processor's checkpoint integration tests; writes stream-e2e, processor-int, then embeds the freshness numbers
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
test-all: test stream-test test-e2e stream-e2e correctness guarantees ## Everything above, in order
guarantees: ## Every claim of docs/delivery-guarantees.md proved by a passing, current test; crash matrix complete; no Postgres events outside the archive (what CI runs)
	pnpm --filter @eventpulse/fault-injector build >/dev/null
	scripts/check-no-pg-events.sh
	$(GCHECK) check
