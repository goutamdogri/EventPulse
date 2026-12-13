#!/usr/bin/env bash
# One command for the whole pipeline (make up):
#   Postgres + Redis + observability containers, the 3 Kafka brokers + topics + Schema Registry, migrations, schema
#   registration (make schemas), tenants (scripts/seed-tenants.sh), build, sink-clickhouse (group sink-clickhouse ->
#   ClickHouse events_raw: the only events sink since S4-F9), ingest-api, and, when their .env exists, admin-api +
#   outbox-relay (S3-F4), the processor (S4-F2) and the query API (S4-F8), the rule engine (S5-F7) and the notifier
#   (S5-F8). ClickHouse is migrated (make ch-migrate). In dev the webhook simulator runs on :8090 too (WEBHOOK_SIM=0
#   skips it). Stage 9: the realtime gateway after the query API: GW_INSTANCES instances (default 2: gw-1 :8120,
#   gw-2 :8121; 1-4: gw-3 :8122, gw-4 :8124, since :8123 is ClickHouse), reached through the Envoy edge :8080 (GW=0 skips them).
# The Node processes run in the background; pids and logs go to .run/. Stop them with make down (scripts/down.sh).
# Uses each service's .env (services/<name>/.env).
# APPS=containers (make apps-up-containers, Stage 7 step 1a): the same data plane, migrations and seeds, then the
# services as containers (deploy/compose/docker-compose.apps.yml, images from make images) instead of host processes.
set -euo pipefail
cd "$(dirname "$0")/.."
RUN=.run; mkdir -p "$RUN"

running() { [ -f "$RUN/$1.pid" ] && kill -0 "$(cat "$RUN/$1.pid")" 2>/dev/null; }
# Stage 7 (RAM budget, docs/design/deployment.md): compose and the k3d cluster never run at the same time
if [ "${FORCE:-0}" != 1 ] && docker ps --format '{{.Names}}' | grep -q '^k3d-eventpulse-'; then echo "the k3d cluster runs (make k8s-down, or k3d cluster stop eventpulse; FORCE=1 overrides)"; exit 1; fi
if running ingest-api || running admin-api || running outbox-relay || running sink-clickhouse || running processor || running query-api || running rule-engine || running notifier || running webhook-sim || running realtime-gateway-1 || running realtime-gateway-2 || running realtime-gateway-3 || running realtime-gateway-4; then echo "already running (make down to stop)"; exit 1; fi
APPS_COMPOSE=deploy/compose/docker-compose.apps.yml
if [ -n "$(docker compose -f "$APPS_COMPOSE" ps -q 2>/dev/null)" ]; then echo "the services run as containers (make apps-down-containers to stop)"; exit 1; fi
if [ "${APPS:-processes}" = containers ]; then
  for img in $(jq -r '.images[].name' deploy/docker/images.json); do
    docker image inspect "eventpulse/$img:${EP_IMAGE_TAG:-local}" >/dev/null 2>&1 || { echo "image eventpulse/$img:${EP_IMAGE_TAG:-local} missing: make images"; exit 1; }
  done
fi

echo "[1/6] Postgres + ClickHouse + observability"
scripts/envoy-config.sh >/dev/null   # Stage 7 step 5: the edge's config, from the template shared with Kubernetes
docker compose -f infra/compose/docker-compose.yml up -d >/dev/null   # runtime + monitoring + test + edge groups (one project)
echo "[2/6] Kafka (3 brokers) + topics"
docker compose -f infra/compose/docker-compose.kafka.yml up -d >/dev/null
for i in $(seq 1 120); do
  [ "$(docker inspect -f '{{.State.Health.Status}}' ep-kafka1 ep-kafka2 ep-kafka3 2>/dev/null | sort -u)" = healthy ] && break
  [ "$i" = 120 ] && { echo "brokers not healthy after 120 s"; exit 1; }; sleep 1
done
docker wait ep-kafka-init >/dev/null   # topic creation (idempotent) finished
for i in $(seq 1 60); do docker exec ep-postgres pg_isready -q 2>/dev/null && break; sleep 1; done
echo "[3/6] migrations (Postgres + ClickHouse) + schemas"
# S4-F9: while the Stage 1-3 events table is not archived yet, migration 0011 goes through the retire script, which
# first checks that the Postgres sink's groups are drained (it refuses otherwise, and so does make up).
if [ "$(docker exec ep-postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Atqc "select to_regclass('"'"'events'"'"') is not null"' 2>/dev/null)" = t ]; then
  scripts/retire-pg-sink.sh
fi
pnpm --filter @eventpulse/pg-migrate migrate:up >/dev/null
for i in $(seq 1 60); do [ "$(docker inspect -f '{{.State.Health.Status}}' ep-clickhouse 2>/dev/null)" = healthy ] && break; [ "$i" = 60 ] && { echo "clickhouse not healthy after 60 s"; exit 1; }; sleep 1; done
pnpm --filter @eventpulse/clickhouse build >/dev/null
node --env-file-if-exists=infra/compose/.env tools/ch-migrate/src/cli.ts up >/dev/null
for i in $(seq 1 120); do curl -sf localhost:8081/subjects >/dev/null && break; [ "$i" = 120 ] && { echo "schema registry not up after 120 s"; exit 1; }; sleep 1; done
pnpm --filter @eventpulse/schema build >/dev/null
node tools/schema-check/src/cli.ts register >/dev/null   # idempotent: the API only looks its schema id up
scripts/seed-tenants.sh >/dev/null                         # S3-F4: tenants from ingest-api's API_KEYS
# S6-F5 (step 5b/5c): the shard directory: its migrations, the compose shards, the seed Redis rings, every existing
# tenant placed on s1 and every API key indexed (idempotent)
pnpm --filter @eventpulse/pg-migrate -s migrate:shards >/dev/null
pnpm --filter @eventpulse/pg-migrate -s migrate:directory >/dev/null
pnpm --filter @eventpulse/shard-migrator -s build:deps >/dev/null
node --env-file-if-exists=infra/compose/.env tools/shard-migrator/src/cli.ts bootstrap >/dev/null   # S6-F5 5c: + existing tenants on s1, keys indexed
if [ "${APPS:-processes}" = containers ]; then
  echo "[4/4] services as containers ($APPS_COMPOSE, tag ${EP_IMAGE_TAG:-local})"
  mapfile -t svcs < <(deploy/compose/apps-env.sh)
  if printf '%s\n' "${svcs[@]}" | grep -qx notifier && [ "${WEBHOOK_SIM:-1}" != 0 ]; then svcs+=(webhook-sim); fi
  docker compose -f "$APPS_COMPOSE" up -d --wait --wait-timeout 120 "${svcs[@]}"
  echo "pipeline up (containers: ${svcs[*]}). logs: docker compose -f $APPS_COMPOSE logs <service>   stop: make apps-down-containers"
  exit 0
fi
echo "[4/6] build"
pnpm --filter @eventpulse/ingest-api build >/dev/null
pnpm --filter @eventpulse/admin-api --filter @eventpulse/outbox-relay build >/dev/null
pnpm --filter @eventpulse/sink-clickhouse --filter @eventpulse/processor --filter @eventpulse/query-api build >/dev/null
pnpm --filter @eventpulse/rule-engine --filter @eventpulse/notifier --filter @eventpulse/webhook-signing build >/dev/null
pnpm --filter @eventpulse/partition-maint build >/dev/null   # S6-F1
pnpm --filter @eventpulse/tenant-migrator build >/dev/null   # S6-F6
[ "${GW:-1}" = 0 ] || pnpm --filter @eventpulse/realtime-gateway build >/dev/null   # Stage 9

start() { # name dir port
  # Stage 7 step 2b: the OpenTelemetry preload (packages/telemetry) patches http/pg/ioredis/undici before the app loads;
  # traces go to the collector on :4317 (OTEL_SDK_DISABLED=true turns it off)
  # Stage 9 step 9.4: a gateway holds one fd per connection; a soft limit of 1024 is the first wall it would hit
  (cd "services/$2" && { [ "$2" != realtime-gateway ] || ulimit -n "$(ulimit -Hn)" 2>/dev/null || true; } && exec node --import @eventpulse/telemetry/register --env-file=.env dist/main.js) >"$RUN/$1.log" 2>&1 &
  echo $! >"$RUN/$1.pid"
  for i in $(seq 1 60); do curl -sf "localhost:$3/readyz" >/dev/null && return 0; sleep 1; done
  echo "$1 not ready after 60 s, see $RUN/$1.log"; return 1
}
[ -f services/sink-clickhouse/.env ] || { echo "services/sink-clickhouse/.env missing (copy .env.example): it is the events sink"; exit 1; }
echo "[5/6] sink-clickhouse (groups sink-clickhouse, -late, -agg, :8030)"
start sink-clickhouse sink-clickhouse 8030
echo "[6/6] ingest-api (:8000)"
start ingest-api ingest-api 8000
# S3-F4: tenant config admin API and the outbox relay; S4-F2: the processor; S4-F8: the query API; S5: the rule
# engine and the notifier; S6-F1: partition-maint; S6-F6: tenant-migrator (each skipped without its .env).
for svc in "admin-api 8020" "outbox-relay 8021" "processor 8040" "query-api 8050" "rule-engine 8060" "notifier 8070" "partition-maint 8110" "tenant-migrator 8100"; do
  set -- $svc
  if [ -f "services/$1/.env" ]; then echo "[+] $1 (:$2)"; start "$1" "$1" "$2"; else echo "[skip] $1: no services/$1/.env (copy .env.example)"; fi
done
# Stage 9: the realtime gateway, after the query API (it issues the tickets). GW=0 skips it. Step 8 (S9-F6): every
# instance reads all of aggregates.out and alerts.changed itself (ADR 0036), so they start one after the other: each
# warm-up has the broker to itself. PORT and GW_INSTANCE_ID from the environment win over the shared .env.
if [ "${GW:-1}" = 0 ]; then echo "[skip] realtime-gateway: GW=0"
elif [ -f services/realtime-gateway/.env ]; then
  case "${GW_INSTANCES:-2}" in 1|2|3|4) ;; *) echo "GW_INSTANCES must be 1-4, got ${GW_INSTANCES}"; exit 1 ;; esac
  for i in $(seq 1 "${GW_INSTANCES:-2}"); do
    port=$((8119 + i)); [ "$i" = 4 ] && port=8124   # :8123 is ClickHouse's HTTP port
    echo "[+] realtime-gateway gw-$i (:$port)"
    PORT=$port GW_INSTANCE_ID="gw-$i" start "realtime-gateway-$i" realtime-gateway "$port"
  done
else echo "[skip] realtime-gateway: no services/realtime-gateway/.env (copy .env.example)"; fi
# S6-F5 (step 5c): outbox-relay relays the directory and every shard itself (RELAY_SOURCES=directory, one leader per
# database); the separate directory-relay of step 5b is gone.
# S5-F8: the webhook simulator for local endpoints (dev only; the notifier needs the dev SSRF settings to reach it)
if [ "${WEBHOOK_SIM:-1}" != 0 ] && [ "${NODE_ENV:-}" != production ]; then
  echo "[+] webhook-sim (:8090, dev)"
  (cd tools/webhook-sim && exec node src/cli.ts --port 8090) >"$RUN/webhook-sim.log" 2>&1 &
  echo $! >"$RUN/webhook-sim.pid"
  for i in $(seq 1 30); do curl -sf localhost:8090/_health >/dev/null && break; [ "$i" = 30 ] && echo "webhook-sim not up after 30 s, see $RUN/webhook-sim.log"; sleep 1; done
fi
# S7-F9 (steps 4a / 4b): the canary (one traced event every 5 s for the reserved tenant __canary, each acknowledged one
# checked in ClickHouse: AcknowledgedEventLost) when ingest-api knows a "<key>:__canary" API key, and the deadman checker
# of the alerting pipeline (Alertmanager's Watchdog -> :8141; silence -> webhook-sim /alerts/deadman). tools/canary.
canary_key=$(grep -E '^API_KEYS=' services/ingest-api/.env 2>/dev/null | sed 's/^API_KEYS=//; s/["'"'"']//g' | tr ',' '\n' | awk -F: '$2 == "__canary" { print $1; exit }')
if [ -n "$canary_key" ]; then
  echo "[+] canary (:8140)"
  reader_pw=$(grep -E '^CLICKHOUSE_READER_PASSWORD=' infra/compose/.env | cut -d= -f2-)
  # through the edge (Envoy :8080), like every client from step 5 on
  (cd tools/canary && PORT=8140 INGEST_URL=http://localhost:8080 CANARY_API_KEY="$canary_key" CLICKHOUSE_PASSWORD="$reader_pw" exec node src/main.ts) >"$RUN/canary.log" 2>&1 &
  echo $! >"$RUN/canary.pid"
else
  echo "[skip] canary: no <key>:__canary in the API_KEYS of services/ingest-api/.env (see its .env.example)"
fi
echo "[+] deadman (:8141)"
(cd tools/canary && MODE=deadman PORT=8141 DEADMAN_ALERT_URL=http://localhost:8090/alerts/deadman exec node src/main.ts) >"$RUN/deadman.log" 2>&1 &
echo $! >"$RUN/deadman.pid"
echo "pipeline up. logs: $RUN/*.log   lag: scripts/lag.sh   audit: make audit   stop: make down"
