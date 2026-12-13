#!/usr/bin/env bash
# Stage 7 step 7a (CI job `integration`, make ci-integration SUITE=...): the integration suites that need only the
# compose data plane, on a CI runner (or a laptop with nothing else running).
#
#   scripts/ci/integration.sh redis       packages/ratelimit (Lua vs oracle, lease, usage), the limiter bench smoke,
#                                          packages/cache (L2 + Toxiproxy cut), packages/redis-ring
#   scripts/ci/integration.sh postgres    admin-api (writes + outbox + webhook SSRF guard, S5-F6/F9),
#                                          partition-maint (S6-F1), shard schema parity, packages/shard-router
#   scripts/ci/integration.sh lifecycle   tests/lifecycle (S7-F1): liveness independent of dependencies, SIGTERM
#                                          under load on ingest-api, consumer handover
#   scripts/ci/integration.sh up          only start and prepare the data plane (debugging)
#
# The data plane is the SAME compose files as the developer loop (no second definition that drifts), with one
# generated override: the cpuset pins of the dev machine's 12 cores are dropped (a runner has 4). Kafka runs its 3
# brokers (RF 3 topics, as locally); a 16 GB runner holds runtime + Kafka with room to spare.
# Prepares: env files (scripts/ci/env.sh), test databases migrated (core, shards, directory, ClickHouse), shard
# directory bootstrapped, schemas registered, Toxiproxy proxies created.
# Long suites (stream-e2e, correctness, rules-e2e, sharding-int, observability-int ...) stay local and are checked
# through their stamped reports by job `guarantees` (policy since Stage 3).
set -euo pipefail
cd "$(dirname "$0")/../.."
SUITE=${1:?usage: scripts/ci/integration.sh redis|postgres|lifecycle|up}
OUT=.run/ci; mkdir -p "$OUT"
log() { printf '[ci-int %s] %s\n' "$(date +%H:%M:%S)" "$*"; }

scripts/ci/env.sh

# --- the override: no cpuset pins (generated from the files themselves, so a new service is covered) ---
RT_FILES=(-f infra/compose/docker-compose.runtime.yml -f infra/compose/docker-compose.test.yml)
KF_FILES=(-f infra/compose/docker-compose.kafka.yml)
override() { # out, compose files...
  local out=$1; shift
  { echo 'services:'; docker compose "$@" config --services | sed 's/.*/  &:\n    cpuset: !reset null/'; } >"$out"
}
override "$OUT/runtime.override.yml" "${RT_FILES[@]}"
override "$OUT/kafka.override.yml" "${KF_FILES[@]}"
RT=(docker compose "${RT_FILES[@]}" -f "$OUT/runtime.override.yml")
KF=(docker compose "${KF_FILES[@]}" -f "$OUT/kafka.override.yml")

dump_logs() {
  log "container logs -> $OUT/compose-*.log"
  "${RT[@]}" logs --no-color >"$OUT/compose-runtime.log" 2>&1 || true
  "${KF[@]}" logs --no-color >"$OUT/compose-kafka.log" 2>&1 || true
}
on_exit() { local rc=$?; [ "$rc" = 0 ] || dump_logs; exit "$rc"; }
trap on_exit EXIT

log "data plane: runtime (Postgres fleet, PgBouncer, Redis, ClickHouse) + Toxiproxy"
"${RT[@]}" up -d --quiet-pull
log "Kafka: 3 brokers + topics + Schema Registry"
"${KF[@]}" up -d --quiet-pull
wait_healthy() { # seconds, containers...
  local t=$1; shift
  for i in $(seq 1 "$t"); do
    [ "$(docker inspect -f '{{.State.Health.Status}}' "$@" 2>/dev/null | sort -u)" = healthy ] && return 0
    sleep 1
  done
  log "not healthy after $t s: $(docker inspect -f '{{.Name}} {{.State.Health.Status}}' "$@" 2>&1 | tr '\n' ' ')"; return 1
}
wait_healthy 180 ep-postgres ep-pgbouncer ep-pg-directory ep-redis ep-redis-cache ep-clickhouse
wait_healthy 180 ep-kafka1 ep-kafka2 ep-kafka3
docker wait ep-kafka-init >/dev/null
for i in $(seq 1 120); do curl -sf localhost:8081/subjects >/dev/null && break; [ "$i" = 120 ] && { log "schema registry not up"; exit 1; }; sleep 1; done

log "build the shared packages"
pnpm --filter "./packages/*" build >"$OUT/build-packages.log" 2>&1 || { tail -40 "$OUT/build-packages.log"; exit 1; }

log "test databases: core, shards, directory, ClickHouse; directory bootstrap; schemas; Toxiproxy"
make -s migrate-test >/dev/null
make -s ch-migrate-test >/dev/null
make -s shard-bootstrap-test >/dev/null
make -s directory-seed-test >/dev/null
make -s schemas >/dev/null
make -s toxiproxy >/dev/null

run() { log "suite: $*"; "$@"; }
case "$SUITE" in
  up) log "data plane ready" ;;
  redis)
    run pnpm --filter @eventpulse/ratelimit test:integration
    run make -s limiter-bench-smoke
    run pnpm --filter @eventpulse/cache test:integration
    run pnpm --filter @eventpulse/redis-ring test:integration
    ;;
  postgres)
    run pnpm --filter @eventpulse/admin-api test:integration
    run make -s partition-maint-test-int
    run make -s shard-parity-test
    run pnpm --filter @eventpulse/shard-router test:integration
    ;;
  lifecycle)
    run make -s lifecycle-e2e
    ;;
  *) echo "unknown suite $SUITE (redis | postgres | lifecycle | up)"; exit 2 ;;
esac
log "suite $SUITE passed"
