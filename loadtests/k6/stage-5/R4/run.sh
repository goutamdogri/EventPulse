#!/usr/bin/env bash
# R4 Redis latency: slow Redis down with Toxiproxy and watch what it does to ingest, with and without tight timeouts.
# ONE command runs the whole experiment:  ./run.sh
#
# The ingest-api on :$PORT talks to Redis THROUGH Toxiproxy (REDIS_URL=redis://localhost:16379, proxy "redis" ->
# redis:6379). All of its Redis clients go that way: the limiter (1 call per request), the idempotency store (begin
# before Kafka, complete after: 2 calls per request) and the usage counters (background). For every latency level a
# Toxiproxy "latency" toxic adds LEVEL ms to every reply from Redis; "blackhole" is a "timeout" toxic with timeout 0:
# Redis never answers and the connection is never closed.
#
# Variants (the node is restarted for each, the toxic changes between levels):
#   tight   the current budgets: limiter LIMITER_TIMEOUT_MS=5 + breaker, idempotency REDIS_COMMAND_TIMEOUT_MS=50 + breaker
#   none    no useful timeout: both 60000 ms, both breakers off ("a missing client timeout")
# Both: one tenant at RATE req/s (far below its limit), node guard INGEST_MAX_INFLIGHT=4096 (default), tenant
# max_inflight 10000 (the maximum), so the node guard is what bounds a hang.
#
# Usage:  DRY_RUN=1 ./run.sh
#         REPEATS=1 LEVELS="0 20" VARIANTS=tight RESULTS_NAME=r4-trial ./run.sh     plumbing trial (never quoted)
#         ./run.sh                                          the full experiment (about 30 min)
set -euo pipefail

# ---- 1. Settings ----------------------------------------------------------------
EXP_ID="R4"
RESULTS_NAME="${RESULTS_NAME:-r4-$(date +%Y%m%d-%H%M)}"
VARIANTS="${VARIANTS:-tight none}"
LEVELS="${LEVELS:-0 5 20 100 500}"     # ms added to every Redis reply (rotated per repeat)
BLACKHOLE="${BLACKHOLE:-1}"            # 1 = also a blackhole level, always LAST for a variant (a hung node is restarted after it)
REPEATS="${REPEATS:-3}"
DURATION="${DURATION:-40s}"
RATE="${RATE:-200}"
TENANT_LIMIT="${TENANT_LIMIT:-1000}"   # rate_per_s and burst: the limiter always says yes, so only Redis' speed matters
SETTLE="${SETTLE:-3}"                  # seconds between applying a toxic and starting k6
PORT="${PORT:-8001}"
SERVER_CPUS="${SERVER_CPUS:-0,6}"
TOXI_URL="${TOXI_URL:-http://localhost:8474}"
PROXY="${PROXY:-redis}"
PROXY_URL="${PROXY_URL:-redis://localhost:16379}"
GAP="${GAP:-5}"
ADMIN_URL="${ADMIN_URL:-http://localhost:8020}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
DRY_RUN="${DRY_RUN:-0}"

BASE_URL="http://localhost:$PORT"
ROUTE="/healthz"
TOXIC=r4_fault

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
RUNNER="$K6_DIR/runner.sh"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY_TSV="$OUT/summary.tsv"
KEYS_FILE="$REPO/.run/r4-tenants.env"
SERVER_CMD='taskset -c "$SERVER_CPUS" node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js'

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[r4 %(%H:%M:%S)T] %s\n' -1 "$*"; }
secs() { case "$1" in *m) echo $(( ${1%m} * 60 ));; *s) echo "${1%s}";; *) echo "$1";; esac; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
levels_for() { echo "$(rotate "$1" $LEVELS)$([ "$BLACKHOLE" = 1 ] && echo blackhole)"; }

# ---- 3. Plan -------------------------------------------------------------------
n_lvl=$(( $(wc -w <<<"$LEVELS") + (BLACKHOLE == 1 ? 1 : 0) )); n_var=$(wc -w <<<"$VARIANTS")
total_s=$(( REPEATS * n_var * (15 + n_lvl * ($(secs "$DURATION") + SETTLE + GAP + 5)) ))
log "R4 plan: variants [$VARIANTS] x levels [$LEVELS$([ "$BLACKHOLE" = 1 ] && echo ' blackhole')] ms x $REPEATS repeats, $DURATION each at $RATE req/s"
log "  ingest-api :$PORT -> Toxiproxy $PROXY ($PROXY_URL), pinned to $SERVER_CPUS; about $(( total_s / 60 )) min; results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  for rep in $(seq 1 "$REPEATS"); do
    for v in $(rotate $((rep - 1)) $VARIANTS); do log "  rep $rep $v: $(levels_for $((rep - 1)))"; done
  done
  log "DRY_RUN=1: nothing was started or measured"
  exit 0
fi

# ---- 4. Helpers ----------------------------------------------------------------------
prom() {
  curl -fsS --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode "query=$1" --data-urlencode "time=$2" 2>/dev/null \
    | jq -r '.data.result[0].value[1] // empty' 2>/dev/null | awk '{ if ($1 == "NaN") print ""; else printf "%.4g", $1 }'
}
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

# Toxiproxy HTTP API. "downstream" = data from Redis back to the node: every reply arrives LEVEL ms later, so each
# round trip gets LEVEL ms longer (the latency toxic delays each chunk from the time it arrived: no throughput cap).
toxic_clear() { curl -fsS -X DELETE "$TOXI_URL/proxies/$PROXY/toxics/$TOXIC" >/dev/null 2>&1 || true; }
toxic_set() {   # toxic_set <level>
  toxic_clear
  case "$1" in
    0) return 0 ;;
    blackhole) curl -fsS -X POST "$TOXI_URL/proxies/$PROXY/toxics" -H 'Content-Type: application/json' \
                 -d "{\"name\":\"$TOXIC\",\"type\":\"timeout\",\"stream\":\"downstream\",\"toxicity\":1,\"attributes\":{\"timeout\":0}}" >/dev/null ;;
    *) curl -fsS -X POST "$TOXI_URL/proxies/$PROXY/toxics" -H 'Content-Type: application/json' \
         -d "{\"name\":\"$TOXIC\",\"type\":\"latency\",\"stream\":\"downstream\",\"toxicity\":1,\"attributes\":{\"latency\":$1,\"jitter\":0}}" >/dev/null ;;
  esac
}

preflight() {
  for c in node jq curl python3 taskset ss k6 docker; do command -v "$c" >/dev/null || die "'$c' not found"; done
  [ -x "$RUNNER" ] || die "$RUNNER missing or not executable"
  [ -f "$REPO/services/ingest-api/dist/main.js" ] || die "ingest-api is not built: pnpm --filter ingest-api build"
  [ -z "$(ss -Htln "( sport = :$PORT )")" ] || die "something already listens on :$PORT"
  curl -fsS --max-time 3 "$TOXI_URL/proxies/$PROXY" >/dev/null || die "Toxiproxy proxy \"$PROXY\" missing at $TOXI_URL (make toxiproxy)"
  # the proxy points at redis:6379 = ep-redis; standalone mode needs it to be the primary (after R3: make redis-failback)
  [ "$("$REPO/scripts/redis.sh" primary 2>/dev/null)" = ep-redis ] || die "ep-redis is not the ep-main primary: make redis-failback"
  curl -fsS --max-time 3 "$ADMIN_URL/healthz" >/dev/null || die "admin-api not reachable at $ADMIN_URL (make up)"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null || log "WARN: Prometheus not ready: the in-flight and fallback columns stay empty"
  toxic_clear
}

env_snapshot() {
  {
    echo "experiment: $EXP_ID   date: $(date -Is)"
    echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
    echo "kernel: $(uname -r)   cpus: $(nproc)   node: $(node -v)   k6: $(k6 version 2>/dev/null | head -1)"
    echo "ingest-api :$PORT pinned to $SERVER_CPUS, REDIS_URL=$PROXY_URL (Toxiproxy $PROXY); k6 pinned to ${K6_CPUS:-runner.sh default}"
    echo "settings: VARIANTS=[$VARIANTS] LEVELS=[$LEVELS] BLACKHOLE=$BLACKHOLE REPEATS=$REPEATS DURATION=$DURATION RATE=$RATE SETTLE=$SETTLE"
    echo "tenant: r4_t limit $TENANT_LIMIT/s burst $TENANT_LIMIT max_inflight 10000; node guard INGEST_MAX_INFLIGHT default 4096"
    echo "toxiproxy: $(curl -fsS "$TOXI_URL/version" 2>/dev/null)   proxy: $(curl -fsS "$TOXI_URL/proxies/$PROXY" | jq -c '{listen, upstream, enabled}')"
  } > "$OUT/env.txt"
}

seed_tenant() (
  # subshell: the .env files set PORT (admin-api's) and must not leak into this script
  set -a; . "$REPO/infra/compose/.env"; . "$REPO/services/admin-api/.env"; set +a
  : "${ADMIN_API_KEY:?ADMIN_API_KEY (services/admin-api/.env)}"
  docker exec ep-postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -qc "INSERT INTO tenants (tenant_id, name) VALUES ('r4_t','r4_t') ON CONFLICT DO NOTHING"
  admin() { curl -fsS -X "$1" "$ADMIN_URL$2" -H "Authorization: Bearer $ADMIN_API_KEY" -H 'content-type: application/json' ${3:+-d "$3"}; }
  admin PUT /v1/admin/tenants/r4_t/limits "{\"rate_per_s\":$TENANT_LIMIT,\"burst\":$TENANT_LIMIT,\"max_payload_bytes\":4096,\"max_inflight\":10000,\"action_rate_per_min\":60,\"action_concurrency\":4,\"max_rules\":100}" >/dev/null
  mkdir -p "$(dirname "$KEYS_FILE")"
  echo "R4_KEY=$(admin POST /v1/admin/tenants/r4_t/api-keys '{"label":"r4"}' | jq -r .api_key)" >"$KEYS_FILE"
)

# ---- 5. Server -----------------------------------------------------------------------
SERVER_PID=""; LAUNCH_PID=""
listener_pid() { ss -Htlnp "( sport = :$PORT )" 2>/dev/null | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2 || true; }
start_server() {   # start_server <variant>
  stop_server
  local budget=(LIMITER_TIMEOUT_MS=5 REDIS_COMMAND_TIMEOUT_MS=50)   # tight = the defaults, written out
  if [ "$1" = none ]; then
    # 60 s = "no timeout" for a 40 s run; breakers off (failures 0) and the error-rate trigger never reached (1.0)
    budget=(LIMITER_TIMEOUT_MS=60000 REDIS_COMMAND_TIMEOUT_MS=60000 LIMITER_BREAKER_FAILURES=0 LIMITER_BREAKER_ERROR_RATE=1 IDEM_BREAKER_FAILURES=0)
  fi
  env "${budget[@]}" AUTH_SOURCE=postgres REDIS_MODE=standalone REDIS_URL="$PROXY_URL" LIMITER_FAILURE_POLICY=local LIMITER_EXPECTED_NODES=1 \
    RATE_LIMIT_ENABLED=true LIMITER_ALGORITHM=token LIMITER_MODE=direct PORT="$PORT" SERVER_CPUS="$SERVER_CPUS" \
    bash -c "cd \"$REPO\" && exec $SERVER_CMD" >>"$OUT/server-$1.out" 2>&1 &
  LAUNCH_PID=$!
  for _ in $(seq 1 40); do curl -fsS --max-time 1 "$BASE_URL/readyz" >/dev/null 2>&1 && break; sleep 0.5; done
  curl -fsS --max-time 2 "$BASE_URL/readyz" >/dev/null || die "ingest-api ($1) not ready on :$PORT (see $OUT/server-$1.out)"
  SERVER_PID=$(listener_pid)
}
stop_server() {
  local p
  for p in "$SERVER_PID" "$LAUNCH_PID"; do [ -n "$p" ] && kill -0 "$p" 2>/dev/null && kill -TERM "$p" 2>/dev/null; done
  for _ in $(seq 1 20); do [ -z "$(listener_pid)" ] && break; sleep 0.5; done
  # a node hung on a blackholed Redis may not finish its graceful drain: make sure it is gone
  p=$(listener_pid); [ -n "$p" ] && kill -KILL "$p" 2>/dev/null || true
  SERVER_PID=""; LAUNCH_PID=""
  return 0
}
cleanup() { toxic_clear; stop_server; }
trap cleanup EXIT

# ---- 6. One cell ---------------------------------------------------------------------
run_k6() {   # run_k6 <variant> <level> <testid>
  ( cd "$K6_DIR" && env RESULTS_NAME="$RESULTS_NAME" RESULTS_ROOT="$HERE/results" LABEL="$3" REPS=1 \
      SCRIPT="stage-5/R4/script.js" ROUTE="$ROUTE" BASE_URL="$BASE_URL" RATE="$RATE" DURATION="$DURATION" \
      VARIANT="$1" LEVEL="$2" PHASE=measured R4_KEY="$R4_KEY" ./runner.sh )
}

# server side over the run's window (Prometheus); littles_n = RATE x mean response time = what Little's Law says the
# in-flight count should be, next to what the node's gauge says it was
EXTRAS=()
collect_after_run() {   # collect_after_run <t0> <t1> <json>
  local t0=$1 t1=$2 j=$3 w inst avg
  w="$(( t1 - t0 ))s"; inst="job=\"eventpulse-nodejs\",instance=~\".*:$PORT\""
  avg=$(jq -r '.metrics.http_req_duration.avg // 0' "$j")
  EXTRAS=(
    --extra "mean_ms=$(awk -v a="$avg" 'BEGIN { printf "%.1f", a }')"
    --extra "littles_n=$(awk -v a="$avg" -v r="$RATE" 'BEGIN { printf "%.1f", r * a / 1000 }')"
    --extra "inflight_avg=$(prom "avg_over_time(ep_ingest_inflight{$inst}[$w])" "$t1")"
    --extra "inflight_max=$(prom "max_over_time(ep_ingest_inflight{$inst}[$w])" "$t1")"
    --extra "k6_vus_max=$(jq -r '.metrics.vus.max // .metrics.vus_max.max // empty' "$j")"
    --extra "shed_503=$(prom "sum(increase(ep_ingest_node_shed_total{$inst}[$w]))" "$t1")"
    --extra "limiter_fallbacks=$(prom "sum(increase(ep_ratelimit_fallback_total{$inst}[$w]))" "$t1")"
    --extra "idem_fail_open=$(prom "sum(increase(ep_idem_requests_total{$inst,result=\"fail_open\"}[$w]))" "$t1")"
    --extra "check_p99_ms=$(prom "1000 * histogram_quantile(0.99, sum by (le) (increase(ep_ingest_limit_check_duration_seconds_bucket{$inst}[$w])))" "$t1")"
    --extra "timeouts=$(jq -r '.metrics.r4_timeouts.count // 0' "$j")"
  )
}

# ---- 7. Main -------------------------------------------------------------------------
preflight
mkdir -p "$OUT"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
env_snapshot
seed_tenant
. "$KEYS_FILE"

for rep in $(seq 1 "$REPEATS"); do
  for v in $(rotate $((rep - 1)) $VARIANTS); do
    log "rep $rep variant $v: starting a fresh node"
    toxic_clear
    start_server "$v"
    for lvl in $(levels_for $((rep - 1))); do
      testid="r4-${v}-l${lvl}-n${rep}"
      log "  $testid: Redis replies +${lvl} ms"
      toxic_set "$lvl"; sleep "$SETTLE"
      t0=$(date +%s); st=ok
      run_k6 "$v" "$lvl" "$testid" || st=FAILED   # k6 exits non-zero on dropped iterations / failed requests: expected at high levels
      t1=$(date +%s)
      toxic_clear
      record "$testid" measured "$t0" "$t1" "$st"
      sleep 3   # one more scrape before the window is read
      j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
      if [ -n "$j" ]; then
        collect_after_run "$t0" "$t1" "$j"
        python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$RATE" \
          --var "variant=$v" --var "latency_ms=$lvl" --ok-code 202 --fail-code 503 "${EXTRAS[@]}" --out "$SUMMARY_TSV" \
          || log "WARN: analyze.py failed for $testid"
      fi
      sleep "$GAP"
    done
    stop_server   # also clears whatever the blackhole left hanging inside the node
  done
done

[ -s "$SUMMARY_TSV" ] && python3 "$ANALYZE" table "$SUMMARY_TSV"
log "done. Zoom Grafana to the windows in $RUNS_TSV."
