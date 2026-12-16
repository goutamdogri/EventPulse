#!/usr/bin/env bash
# R6 Cache stampede and mass expiry: let the tenant-config cache ("cfg", L1 per node + L2 redis-cache) expire under
# load and count what reaches Postgres, for each cache defense.
# ONE command runs the whole experiment:  ./run.sh
#
# Two ingest nodes (:8001, :8002) read tenant config through the cache with a SHORT TTL (CFG_TTL_MS=10000), so a
# 60 s run sees the cold start plus 5 expiries. Their Postgres connection (DATABASE_URL, used only for cache loads)
# goes through Toxiproxy "pg" (:15434 -> postgres:5432) with +PG_DELAY_MS per reply, so one load takes about 20 ms:
# long enough for many requests to arrive while it runs (that is what a stampede needs).
#
#   part H (hot key)     ONE tenant at 1000 req/s: how many identical loads per expiry?
#   part M (mass expiry) 200 tenants at 2.5 req/s each (500 req/s), all first loaded in the same second: do they
#                        all expire together, and does the origin queue up?
#
# Variants (CACHE_MODE, CFG_TTL_JITTER):
#   naive       no single-flight, no jitter, no refresh-ahead
#   sf          single-flight per process, jitter 0
#   sf-jitter   single-flight, TTL jitter +-20 %
#   full        single-flight, jitter +-20 %, refresh-ahead (XFetch, beta 1), cross-node lease (one node loads)
#
# Usage:  DRY_RUN=1 ./run.sh
#         PARTS=H REPEATS=1 VARIANTS="naive sf" RESULTS_NAME=r6-trial ./run.sh     plumbing trial (never quoted)
#         ./run.sh                                          the full experiment (about 32 min)
set -euo pipefail

# ---- 1. Settings ----------------------------------------------------------------
EXP_ID="R6"
RESULTS_NAME="${RESULTS_NAME:-r6-$(date +%Y%m%d-%H%M)}"
PARTS="${PARTS:-H M}"
VARIANTS="${VARIANTS:-naive sf sf-jitter full}"
REPEATS="${REPEATS:-3}"
DURATION="${DURATION:-60s}"
TTL_MS="${TTL_MS:-10000}"
PG_DELAY_MS="${PG_DELAY_MS:-20}"
HOT_RATE="${HOT_RATE:-1000}"
COLD_TENANTS="${COLD_TENANTS:-200}"
COLD_RATE="${COLD_RATE:-500}"          # all cold tenants together
PORTS="${PORTS:-8001 8002}"
CPUS="${CPUS:-0,6 4,10}"
GAP="${GAP:-5}"
TOXI_URL="${TOXI_URL:-http://localhost:8474}"
PG_PROXY_PORT="${PG_PROXY_PORT:-15434}"
ADMIN_URL="${ADMIN_URL:-http://localhost:8020}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
DRY_RUN="${DRY_RUN:-0}"

ROUTE="/healthz"
TOXIC=r6_pg

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
RUNNER="$K6_DIR/runner.sh"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY_TSV="$OUT/summary.tsv"
HOT_KEY_FILE="$REPO/.run/r6-hot.key"
COLD_KEYS_FILE="$REPO/.run/r6-cold.keys"     # one API key per line
SERVER_CMD='taskset -c "$SERVER_CPUS" node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js'

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[r6 %(%H:%M:%S)T] %s\n' -1 "$*"; }
secs() { case "$1" in *m) echo $(( ${1%m} * 60 ));; *s) echo "${1%s}";; *) echo "$1";; esac; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
has() { [[ " $PARTS " == *" $1 "* ]]; }
ports=($PORTS); cpus=($CPUS)
[ ${#ports[@]} -eq 2 ] && [ ${#cpus[@]} -eq 2 ] || die "PORTS and CPUS need exactly two entries each"
URLS="http://localhost:${ports[0]},http://localhost:${ports[1]}"

# ---- 3. Plan -------------------------------------------------------------------
D=$(secs "$DURATION")
WAVES=$(( 1 + D * 1000 / TTL_MS - (D * 1000 % TTL_MS == 0 ? 1 : 0) ))   # cold start + expiries inside the run
n_runs=$(( $(wc -w <<<"$PARTS") * $(wc -w <<<"$VARIANTS") * REPEATS ))
log "R6 plan: parts [$PARTS] x variants [$VARIANTS] x $REPEATS repeats, $DURATION each, cfg TTL ${TTL_MS} ms ($WAVES load waves per run), Postgres +${PG_DELAY_MS} ms"
log "  H: 1 tenant at $HOT_RATE req/s; M: $COLD_TENANTS tenants at $COLD_RATE req/s total; nodes :${ports[0]} + :${ports[1]}; about $(( n_runs * (D + GAP + 20) / 60 )) min; results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  for rep in $(seq 1 "$REPEATS"); do for p in $PARTS; do log "  rep $rep $p: $(rotate $((rep - 1)) $VARIANTS)"; done; done
  log "DRY_RUN=1: nothing was started or measured"
  exit 0
fi

# ---- 4. Helpers ----------------------------------------------------------------------
prom() {
  curl -fsS --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode "query=$1" --data-urlencode "time=$2" 2>/dev/null \
    | jq -r '.data.result[0].value[1] // empty' 2>/dev/null | awk '{ if ($1 == "NaN") print ""; else printf "%.4g", $1 }'
}
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }
toxic_clear() { curl -fsS -X DELETE "$TOXI_URL/proxies/pg/toxics/$TOXIC" >/dev/null 2>&1 || true; }
toxic_set() {
  toxic_clear
  [ "$PG_DELAY_MS" -gt 0 ] || return 0
  curl -fsS -X POST "$TOXI_URL/proxies/pg/toxics" -H 'Content-Type: application/json' \
    -d "{\"name\":\"$TOXIC\",\"type\":\"latency\",\"stream\":\"downstream\",\"toxicity\":1,\"attributes\":{\"latency\":$PG_DELAY_MS,\"jitter\":0}}" >/dev/null
}
# DATABASE_URL of the ingest .env, pointed at the Toxiproxy port instead of PgBouncer / Postgres
proxied_db_url() {
  local u; u=$(grep -m1 '^DATABASE_URL=' "$REPO/services/ingest-api/.env" | cut -d= -f2-)
  [ -n "$u" ] || die "DATABASE_URL missing in services/ingest-api/.env"
  sed -E "s#@[^/@]+/#@localhost:$PG_PROXY_PORT/#" <<<"$u"
}

preflight() {
  for c in node jq curl python3 taskset ss k6 docker; do command -v "$c" >/dev/null || die "'$c' not found"; done
  [ -x "$RUNNER" ] || die "$RUNNER missing or not executable"
  [ -f "$REPO/services/ingest-api/dist/main.js" ] || die "ingest-api is not built: pnpm --filter ingest-api build"
  local p; for p in "${ports[@]}"; do [ -z "$(ss -Htln "( sport = :$p )")" ] || die "something already listens on :$p (make api-multi-stop?)"; done
  curl -fsS --max-time 3 "$TOXI_URL/proxies/pg" >/dev/null || die "Toxiproxy proxy \"pg\" missing at $TOXI_URL (make toxiproxy)"
  docker exec ep-redis-cache redis-cli -p 6390 PING >/dev/null || die "ep-redis-cache not reachable (make up)"
  curl -fsS --max-time 3 "$ADMIN_URL/healthz" >/dev/null || die "admin-api not reachable at $ADMIN_URL (make up)"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null || log "WARN: Prometheus not ready: the load columns stay empty"
}

env_snapshot() {
  {
    echo "experiment: $EXP_ID   date: $(date -Is)"
    echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
    echo "kernel: $(uname -r)   cpus: $(nproc)   node: $(node -v)   k6: $(k6 version 2>/dev/null | head -1)"
    echo "nodes: :${ports[0]} on ${cpus[0]}, :${ports[1]} on ${cpus[1]}; AUTH_SOURCE=postgres AUTH_CACHE_TTL_MS=3600000 CFG_TTL_MS=$TTL_MS CACHE_PG_POOL_MAX=4 (default) CACHE_ORIGIN_CONCURRENCY=16 (default)"
    echo "database: through Toxiproxy pg :$PG_PROXY_PORT -> postgres:5432, +$PG_DELAY_MS ms per reply; L2 redis-cache :6390"
    echo "settings: PARTS=[$PARTS] VARIANTS=[$VARIANTS] REPEATS=$REPEATS DURATION=$DURATION HOT_RATE=$HOT_RATE COLD_TENANTS=$COLD_TENANTS COLD_RATE=$COLD_RATE GAP=$GAP"
  } > "$OUT/env.txt"
}

# One hot tenant (limit 5000/s so the limiter never says no) and COLD_TENANTS cold ones (default limits: 100/s is
# far above 2.5/s). Keys are created once and reused by later runs of this script.
seed_tenants() (
  set -a; . "$REPO/infra/compose/.env"; . "$REPO/services/admin-api/.env"; set +a
  : "${ADMIN_API_KEY:?ADMIN_API_KEY (services/admin-api/.env)}"
  admin() { curl -fsS -X "$1" "$ADMIN_URL$2" -H "Authorization: Bearer $ADMIN_API_KEY" -H 'content-type: application/json' ${3:+-d "$3"}; }
  mkdir -p "$(dirname "$HOT_KEY_FILE")"
  local n have; have=$( [ -f "$COLD_KEYS_FILE" ] && wc -l <"$COLD_KEYS_FILE" || echo 0 )
  if [ -s "$HOT_KEY_FILE" ] && [ "$have" -ge "$COLD_TENANTS" ]; then exit 0; fi
  log "seeding r6_hot and $COLD_TENANTS cold tenants (once)"
  docker exec ep-postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -qc \
    "INSERT INTO tenants (tenant_id, name) SELECT t, t FROM (SELECT 'r6_hot' AS t UNION ALL SELECT 'r6_c' || g FROM generate_series(1, $COLD_TENANTS) g) s ON CONFLICT DO NOTHING"
  admin PUT /v1/admin/tenants/r6_hot/limits '{"rate_per_s":5000,"burst":5000,"max_payload_bytes":4096,"max_inflight":10000,"action_rate_per_min":60,"action_concurrency":4,"max_rules":100}' >/dev/null
  admin POST /v1/admin/tenants/r6_hot/api-keys '{"label":"r6"}' | jq -r .api_key >"$HOT_KEY_FILE"
  : >"$COLD_KEYS_FILE"
  for n in $(seq 1 "$COLD_TENANTS"); do
    admin POST "/v1/admin/tenants/r6_c$n/api-keys" '{"label":"r6"}' | jq -r .api_key >>"$COLD_KEYS_FILE"
  done
)

# ---- 5. Servers ----------------------------------------------------------------------
listener_pid() { ss -Htlnp "( sport = :$1 )" 2>/dev/null | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2 || true; }
variant_env() {
  case "$1" in
    naive)     echo "CACHE_MODE=naive CFG_TTL_JITTER=0" ;;
    sf)        echo "CACHE_MODE=singleflight CFG_TTL_JITTER=0" ;;
    sf-jitter) echo "CACHE_MODE=singleflight CFG_TTL_JITTER=0.2" ;;
    full)      echo "CACHE_MODE=full CFG_TTL_JITTER=0.2" ;;
    *) die "unknown variant $1" ;;
  esac
}
start_nodes() {   # start_nodes <variant>
  stop_nodes
  local i db; db=$(proxied_db_url)
  for i in 0 1; do
    env $(variant_env "$1") DATABASE_URL="$db" AUTH_SOURCE=postgres AUTH_CACHE_TTL_MS=3600000 CFG_TTL_MS="$TTL_MS" \
      CACHE_L2=redis PORT="${ports[$i]}" SERVER_CPUS="${cpus[$i]}" \
      bash -c "cd \"$REPO\" && exec $SERVER_CMD" >>"$OUT/server-${ports[$i]}.out" 2>&1 &
  done
  local p; for p in "${ports[@]}"; do
    for _ in $(seq 1 40); do curl -fsS --max-time 1 "http://localhost:$p/readyz" >/dev/null 2>&1 && break; sleep 0.5; done
    curl -fsS --max-time 2 "http://localhost:$p/readyz" >/dev/null || die "ingest-api :$p ($1) not ready (see $OUT/server-$p.out)"
  done
}
stop_nodes() {
  local p pid
  for p in "${ports[@]}"; do pid=$(listener_pid "$p"); [ -n "$pid" ] && kill -TERM "$pid" 2>/dev/null; done
  for _ in $(seq 1 20); do [ -z "$(listener_pid "${ports[0]}")$(listener_pid "${ports[1]}")" ] && break; sleep 0.5; done
  for p in "${ports[@]}"; do pid=$(listener_pid "$p"); [ -n "$pid" ] && kill -KILL "$pid" 2>/dev/null; done
  return 0
}
# every run starts cold: empty L1 (fresh nodes) and no cfg:* entries in L2 (the api-key cache stays warm)
clear_l2() {
  docker exec ep-redis-cache redis-cli -p 6390 --scan --pattern 'cfg:*' \
    | xargs -r -n 500 docker exec -i ep-redis-cache redis-cli -p 6390 DEL >/dev/null 2>&1 || true
}
cleanup() { toxic_clear; stop_nodes; }
trap cleanup EXIT

# ---- 6. One run -----------------------------------------------------------------------
run_k6() {   # run_k6 <part> <variant> <testid>
  ( cd "$K6_DIR" && env RESULTS_NAME="$RESULTS_NAME" RESULTS_ROOT="$HERE/results" LABEL="$3" REPS=1 \
      SCRIPT="stage-5/R6/script.js" ROUTE="$ROUTE" BASE_URL="http://localhost:${ports[0]}" URLS="$URLS" \
      PART="$1" VARIANT="$2" DURATION="$DURATION" HOT_RATE="$HOT_RATE" COLD_RATE="$COLD_RATE" \
      HOT_KEY="$(cat "$HOT_KEY_FILE")" COLD_KEYS_FILE="$COLD_KEYS_FILE" COLD_TENANTS="$COLD_TENANTS" ./runner.sh )
}

EXTRAS=()
collect_after_run() {   # collect_after_run <t0> <t1> <json>
  local t0=$1 t1=$2 j=$3 w c loads
  w="$(( t1 - t0 ))s"; c="cache=\"cfg\",job=\"eventpulse-nodejs\",instance=~\".*:(${ports[0]}|${ports[1]})\""
  loads=$(prom "sum(increase(ep_cache_origin_loads_total{$c}[$w]))" "$t1")
  EXTRAS=(
    --extra "loads=$loads"
    --extra "loads_per_wave=$(awk -v l="${loads:-}" -v n="$WAVES" 'BEGIN { if (l == "") print ""; else printf "%.1f", l / n }')"
    --extra "peak_loads_s=$(prom "max_over_time(sum(rate(ep_cache_origin_loads_total{$c}[2s]))[$w:1s])" "$t1")"
    --extra "coalesced=$(prom "sum(increase(ep_cache_coalesced_total{$c}[$w]))" "$t1")"
    --extra "lease_waits=$(prom "sum(increase(ep_cache_lease_waits_total{$c}[$w]))" "$t1")"
    --extra "refresh_ahead=$(prom "sum(increase(ep_cache_refresh_ahead_total{$c}[$w]))" "$t1")"
    --extra "inflight_max=$(prom "max_over_time(sum(ep_cache_origin_inflight{$c})[$w:1s])" "$t1")"
    --extra "queue_max=$(prom "max_over_time(sum(ep_cache_origin_queue_depth{$c})[$w:1s])" "$t1")"
    --extra "load_p99_ms=$(prom "1000 * histogram_quantile(0.99, sum by (le) (increase(ep_cache_origin_load_duration_seconds_bucket{$c}[$w])))" "$t1")"
    --extra "stale_served=$(prom "sum(increase(ep_cache_stale_served_total{$c}[$w]))" "$t1")"
    --extra "p999_ms=$(jq -r '.metrics.http_req_duration["p(99.9)"] // empty' "$j" | awk '{ printf "%.1f", $1 }')"
    --extra "slow_reqs=$(jq -r '.metrics.r6_slow.count // 0' "$j")"
  )
}

one_run() {   # one_run <part> <variant> <rep>
  local part=$1 v=$2 rep=$3 testid t0 t1 st=ok j rate
  testid="r6-${part}-${v}-n${rep}"; rate=$([ "$part" = H ] && echo "$HOT_RATE" || echo "$COLD_RATE")
  log "  $testid"
  clear_l2
  start_nodes "$v"
  t0=$(date +%s)
  run_k6 "$part" "$v" "$testid" || st=FAILED
  t1=$(date +%s)
  record "$testid" "measured-$part" "$t0" "$t1" "$st"
  sleep 3   # one more scrape before the window is read
  j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
  if [ -n "$j" ]; then
    collect_after_run "$t0" "$t1" "$j"
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase "measured-$part" --rate "$rate" \
      --var "part=$part" --var "variant=$v" --ok-code 202 --fail-code 503 "${EXTRAS[@]}" --out "$SUMMARY_TSV" \
      || log "WARN: analyze.py failed for $testid"
  fi
  stop_nodes
  sleep "$GAP"
}

# ---- 7. Main -------------------------------------------------------------------------
preflight
mkdir -p "$OUT"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
env_snapshot
seed_tenants
toxic_set
for rep in $(seq 1 "$REPEATS"); do
  for part in $PARTS; do
    for v in $(rotate $((rep - 1)) $VARIANTS); do one_run "$part" "$v" "$rep"; done
  done
done
toxic_clear

[ -s "$SUMMARY_TSV" ] && python3 "$ANALYZE" table "$SUMMARY_TSV"
log "done. Zoom Grafana to the windows in $RUNS_TSV."
