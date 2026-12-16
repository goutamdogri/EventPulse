#!/usr/bin/env bash
# R5 Hot tenant key and token leasing: how far one tenant's bucket (one Redis key) can go, and what leasing blocks
# of tokens to nodes buys (fewer Redis calls) and costs (accuracy, tokens lost when a node dies).
# ONE command runs the whole experiment:  ./run.sh
#
#   A. probe   redis-benchmark INSIDE ep-redis runs the real token_bucket.lua (and lease.lua) as fast as it can: on one
#              key (the hot tenant) and on 100 000 random keys, pipeline 1 and 16. Answers "what is the Redis op
#              ceiling, and is a hot key any slower than spread keys on one Redis?" Database 15, keys deleted after.
#   B. lease   two ingest nodes (:8001, :8002) share ONE tenant (limit 1000/s, burst 1000). k6 offers 2400 req/s,
#              round-robin over the nodes. Variants: LIMITER_MODE=direct, and lease with LEASE_SIZE 10 / 100 / 500.
#              Redis calls per second, admitted vs the ideal (burst + rate x T), lease counters.
#   C. death   the same, direct and lease500, but node :8002 is SIGKILLed at KILL_AT s; k6 sends its share to :8001
#              (a load balancer taking a dead node out). Tokens :8002 held are lost: admitted falls below the ideal.
#
# Usage:  DRY_RUN=1 ./run.sh
#         PARTS=B REPEATS=1 VARIANTS="direct lease100" RESULTS_NAME=r5-trial ./run.sh     plumbing trial (never quoted)
#         ./run.sh                                          the full experiment (about 25 min)
set -euo pipefail

# ---- 1. Settings ----------------------------------------------------------------
EXP_ID="R5"
RESULTS_NAME="${RESULTS_NAME:-r5-$(date +%Y%m%d-%H%M)}"
PARTS="${PARTS:-A B C}"
VARIANTS="${VARIANTS:-direct lease10 lease100 lease500}"    # part B (leaseN = LIMITER_MODE=lease LEASE_SIZE=N)
DEATH_VARIANTS="${DEATH_VARIANTS:-direct lease500}"         # part C
REPEATS="${REPEATS:-3}"
DURATION="${DURATION:-40s}"
RATE="${RATE:-2400}"                  # offered, both nodes together
LIMIT="${LIMIT:-1000}"                # tenant rate_per_s
BURST="${BURST:-1000}"
LEASE_TTL_MS="${LEASE_TTL_MS:-1000}"
KILL_AT="${KILL_AT:-20}"              # part C: seconds into the k6 run
PORTS="${PORTS:-8001 8002}"           # both are scraped by the Prometheus job eventpulse-nodejs
CPUS="${CPUS:-0,6 4,10}"              # one pair per port, same order; k6 keeps 1,2,3,7,8,9
PROBE_N="${PROBE_N:-300000}"          # part A: script calls per redis-benchmark run
PROBE_CLIENTS="${PROBE_CLIENTS:-50}"
GAP="${GAP:-5}"                       # >= 2 s: the bucket is full again (burst / rate = 1 s) before the next run
ADMIN_URL="${ADMIN_URL:-http://localhost:8020}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
DRY_RUN="${DRY_RUN:-0}"

ROUTE="/healthz"
TENANT=r5_t

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
RUNNER="$K6_DIR/runner.sh"
ANALYZE="$K6_DIR/analyze.py"
LUA="$REPO/packages/ratelimit/lua"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY_TSV="$OUT/summary.tsv"
PROBE_TSV="$OUT/probe.tsv"
KEYS_FILE="$REPO/.run/r5-tenants.env"
SERVER_CMD='taskset -c "$SERVER_CPUS" node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js'

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[r5 %(%H:%M:%S)T] %s\n' -1 "$*"; }
secs() { case "$1" in *m) echo $(( ${1%m} * 60 ));; *s) echo "${1%s}";; *) echo "$1";; esac; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
has() { [[ " $PARTS " == *" $1 "* ]]; }
ports=($PORTS); cpus=($CPUS)
[ ${#ports[@]} -eq 2 ] && [ ${#cpus[@]} -eq 2 ] || die "PORTS and CPUS need exactly two entries each"
URLS="http://localhost:${ports[0]},http://localhost:${ports[1]}"

# ---- 3. Plan -------------------------------------------------------------------
D=$(secs "$DURATION")
n_b=$(( $(wc -w <<<"$VARIANTS") * REPEATS )); n_c=$(( $(wc -w <<<"$DEATH_VARIANTS") * REPEATS ))
total_s=0; has A && total_s=120; has B && total_s=$(( total_s + n_b * (D + GAP + 20) )); has C && total_s=$(( total_s + n_c * (D + GAP + 20) ))
log "R5 plan: parts [$PARTS]; tenant $TENANT limit $LIMIT/s burst $BURST; $RATE req/s over :${ports[0]} + :${ports[1]}, $DURATION per run"
log "  B variants [$VARIANTS], C variants [$DEATH_VARIANTS] (kill :${ports[1]} at ${KILL_AT}s), $REPEATS repeats; about $(( total_s / 60 )) min; results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  has A && log "  A: token-hot, token-spread, lease100-hot x pipeline 1,16 x $REPEATS ($PROBE_N calls, $PROBE_CLIENTS clients)"
  for rep in $(seq 1 "$REPEATS"); do
    has B && log "  rep $rep B: $(rotate $((rep - 1)) $VARIANTS)"
    has C && log "  rep $rep C: $(rotate $((rep - 1)) $DEATH_VARIANTS)"
  done
  log "DRY_RUN=1: nothing was started, killed or measured"
  exit 0
fi

# ---- 4. Helpers ----------------------------------------------------------------------
prom() {
  curl -fsS --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode "query=$1" --data-urlencode "time=$2" 2>/dev/null \
    | jq -r '.data.result[0].value[1] // empty' 2>/dev/null | awk '{ if ($1 == "NaN") print ""; else printf "%.6g", $1 }'
}
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }
rcli() { docker exec ep-redis redis-cli "$@"; }

preflight() {
  for c in node jq curl python3 taskset ss k6 docker; do command -v "$c" >/dev/null || die "'$c' not found"; done
  [ -x "$RUNNER" ] || die "$RUNNER missing or not executable"
  [ -f "$REPO/services/ingest-api/dist/main.js" ] || die "ingest-api is not built: pnpm --filter ingest-api build"
  local p; for p in "${ports[@]}"; do [ -z "$(ss -Htln "( sport = :$p )")" ] || die "something already listens on :$p (make api-multi-stop?)"; done
  [ "$("$REPO/scripts/redis.sh" primary 2>/dev/null)" = ep-redis ] || die "ep-redis is not the ep-main primary: make redis-failback"
  docker exec ep-redis sh -c 'command -v redis-benchmark' >/dev/null || die "redis-benchmark not found in ep-redis"
  curl -fsS --max-time 3 "$ADMIN_URL/healthz" >/dev/null || die "admin-api not reachable at $ADMIN_URL (make up)"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null || log "WARN: Prometheus not ready: the Redis-call columns stay empty"
  [ -n "$(curl -fsS "${TOXI_URL:-http://localhost:8474}/proxies/redis/toxics" 2>/dev/null | jq -r '.[]?.name' 2>/dev/null)" ] \
    && log "WARN: a Toxiproxy toxic is active on proxy \"redis\" (not used here: the nodes talk to :6379 directly)"
  return 0
}

env_snapshot() {
  {
    echo "experiment: $EXP_ID   date: $(date -Is)"
    echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
    echo "kernel: $(uname -r)   cpus: $(nproc)   node: $(node -v)   k6: $(k6 version 2>/dev/null | head -1)"
    echo "redis: $(rcli INFO server | grep -m1 redis_version | tr -d '\r')   $(rcli INFO server | grep -m1 io_threads_active | tr -d '\r')"
    echo "nodes: :${ports[0]} on ${cpus[0]}, :${ports[1]} on ${cpus[1]}; REDIS_MODE=standalone (ep-redis :6379), token bucket, LIMITER_FAILURE_POLICY=local LIMITER_EXPECTED_NODES=2"
    echo "settings: PARTS=[$PARTS] VARIANTS=[$VARIANTS] DEATH_VARIANTS=[$DEATH_VARIANTS] REPEATS=$REPEATS DURATION=$DURATION RATE=$RATE LIMIT=$LIMIT BURST=$BURST LEASE_TTL_MS=$LEASE_TTL_MS KILL_AT=$KILL_AT GAP=$GAP"
    echo "probe: PROBE_N=$PROBE_N PROBE_CLIENTS=$PROBE_CLIENTS (redis-benchmark inside ep-redis: shares Redis' CPU)"
  } > "$OUT/env.txt"
}

seed_tenant() (
  # subshell: the .env files set PORT (admin-api's) and must not leak into this script
  set -a; . "$REPO/infra/compose/.env"; . "$REPO/services/admin-api/.env"; set +a
  : "${ADMIN_API_KEY:?ADMIN_API_KEY (services/admin-api/.env)}"
  docker exec ep-postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -qc "INSERT INTO tenants (tenant_id, name) VALUES ('$TENANT','$TENANT') ON CONFLICT DO NOTHING"
  admin() { curl -fsS -X "$1" "$ADMIN_URL$2" -H "Authorization: Bearer $ADMIN_API_KEY" -H 'content-type: application/json' ${3:+-d "$3"}; }
  admin PUT "/v1/admin/tenants/$TENANT/limits" "{\"rate_per_s\":$LIMIT,\"burst\":$BURST,\"max_payload_bytes\":4096,\"max_inflight\":10000,\"action_rate_per_min\":60,\"action_concurrency\":4,\"max_rules\":100}" >/dev/null
  mkdir -p "$(dirname "$KEYS_FILE")"
  echo "R5_KEY=$(admin POST "/v1/admin/tenants/$TENANT/api-keys" '{"label":"r5"}' | jq -r .api_key)" >"$KEYS_FILE"
)

# ---- 5. Part A: the Redis ceiling ----------------------------------------------------
# The scripts are loaded as-is (the --@TEST lines are comments). token_bucket: rate 1000/s = 1000000 milli-tokens/s,
# burst 1000, cost 1. lease: want 100, need 1. Most calls on the hot key are denials (the bucket is empty after the
# first 1000): the same work for Redis (one HGET-ish read, one write, one PEXPIRE).
probe() {
  local sha_t sha_l rep cfg pipe sha key args r
  sha_t=$(rcli -n 15 SCRIPT LOAD "$(cat "$LUA/token_bucket.lua")" | tr -d '\r')
  sha_l=$(rcli -n 15 SCRIPT LOAD "$(cat "$LUA/lease.lua")" | tr -d '\r')
  printf 'config\tpipeline\trep\tcalls_per_s\ttokens_per_call\n' >"$PROBE_TSV"
  for rep in $(seq 1 "$REPEATS"); do
    for cfg in $(rotate $((rep - 1)) token-hot token-spread lease100-hot); do
      for pipe in 1 16; do
        case $cfg in
          token-hot)    sha=$sha_t; key="rl:tb:r5b:hot";            args="1000000 1000 1"; tpc=1 ;;
          token-spread) sha=$sha_t; key="rl:tb:r5b:__rand_int__";   args="1000000 1000 1"; tpc=1 ;;
          lease100-hot) sha=$sha_l; key="rl:tb:r5b:leasehot";       args="1000000 1000 100 1"; tpc=100 ;;
        esac
        r=$(docker exec ep-redis redis-benchmark --dbnum 15 -n "$PROBE_N" -c "$PROBE_CLIENTS" -P "$pipe" -r 100000 -q \
              EVALSHA "$sha" 1 "$key" $args 2>/dev/null | grep -o '[0-9.]* requests per second' | awk '{ print $1 }' | tail -1)
        printf '%s\t%s\t%s\t%s\t%s\n' "$cfg" "$pipe" "$rep" "${r:-}" "$tpc" >>"$PROBE_TSV"
        log "  A rep $rep $cfg pipeline $pipe: ${r:-?} calls/s"
        sleep 2
      done
    done
  done
  # the buckets expire on their own (PEXPIRE = time to refill); delete them anyway
  rcli -n 15 --scan --pattern 'rl:tb:r5b:*' | xargs -r -n 500 docker exec -i ep-redis redis-cli -n 15 DEL >/dev/null 2>&1 || true
  column -t "$PROBE_TSV"
}

# ---- 6. Servers ----------------------------------------------------------------------
listener_pid() { ss -Htlnp "( sport = :$1 )" 2>/dev/null | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2 || true; }
mode_env() {   # mode_env <variant> -> env words
  case "$1" in
    direct)  echo "LIMITER_MODE=direct" ;;
    lease*)  echo "LIMITER_MODE=lease LEASE_SIZE=${1#lease} LEASE_TTL_MS=$LEASE_TTL_MS" ;;
    *) die "unknown variant $1" ;;
  esac
}
start_node() {   # start_node <i> <variant>
  local port=${ports[$1]} cpu=${cpus[$1]}
  env $(mode_env "$2") AUTH_SOURCE=postgres REDIS_MODE=standalone RATE_LIMIT_ENABLED=true LIMITER_ALGORITHM=token LIMITER_FAILURE_POLICY=local \
    LIMITER_EXPECTED_NODES=2 PORT="$port" SERVER_CPUS="$cpu" \
    bash -c "cd \"$REPO\" && exec $SERVER_CMD" >>"$OUT/server-$port.out" 2>&1 &
}
start_nodes() {   # start_nodes <variant>
  stop_nodes
  start_node 0 "$1"; start_node 1 "$1"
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
KILLER_PID=""
cleanup() { [ -n "$KILLER_PID" ] && kill "$KILLER_PID" 2>/dev/null; stop_nodes; }
trap cleanup EXIT

# ---- 7. One run -----------------------------------------------------------------------
run_k6() {   # run_k6 <variant> <phase> <testid>
  ( cd "$K6_DIR" && env RESULTS_NAME="$RESULTS_NAME" RESULTS_ROOT="$HERE/results" LABEL="$3" REPS=1 \
      SCRIPT="stage-5/R5/script.js" ROUTE="$ROUTE" BASE_URL="http://localhost:${ports[0]}" URLS="$URLS" \
      RATE="$RATE" DURATION="$DURATION" VARIANT="$1" PHASE="$2" R5_KEY="$R5_KEY" ./runner.sh )
}

EXTRAS=()
collect_after_run() {   # collect_after_run <t0> <t1> <json>
  local t0=$1 t1=$2 j=$3 w inst ok ideal calls cmds
  w="$(( t1 - t0 ))s"; inst="job=\"eventpulse-nodejs\",instance=~\".*:(${ports[0]}|${ports[1]})\""
  ok=$(jq -r '.metrics.resp_202.count // 0' "$j")
  ideal=$(( BURST + LIMIT * D ))   # a full bucket at the start, refilled at LIMIT/s for the k6 duration
  calls=$(prom "sum(increase(ep_ratelimit_redis_calls_total{$inst}[$w]))" "$t1")
  cmds=$(prom "sum(increase(redis_commands_processed_total{job=\"redis\",instance=\"redis-exporter:9121\"}[$w]))" "$t1")
  EXTRAS=(
    --extra "admitted=$ok" --extra "ideal=$ideal"
    --extra "acc_err=$(( ok - ideal ))"
    --extra "acc_err_pct=$(awk -v a="$ok" -v i="$ideal" 'BEGIN { printf "%.2f", 100 * (a - i) / i }')"
    --extra "limiter_calls_s=$(awk -v c="${calls:-}" -v d="$D" 'BEGIN { if (c == "") print ""; else printf "%.1f", c / d }')"
    --extra "redis_cmds_s=$(awk -v c="${cmds:-}" -v d="$D" 'BEGIN { if (c == "") print ""; else printf "%.0f", c / d }')"
    --extra "local_hits=$(prom "sum(increase(ep_ratelimit_lease_local_hits_total{$inst}[$w]))" "$t1")"
    --extra "leased=$(prom "sum(increase(ep_ratelimit_lease_granted_tokens_total{$inst}[$w]))" "$t1")"
    --extra "expired=$(prom "sum(increase(ep_ratelimit_lease_expired_tokens_total{$inst}[$w]))" "$t1")"
    --extra "fallbacks=$(prom "sum(increase(ep_ratelimit_fallback_total{$inst}[$w]))" "$t1")"
    --extra "rerouted=$(jq -r '.metrics.r5_rerouted.count // 0' "$j")"
  )
}

one_run() {   # one_run <part> <variant> <rep>
  local part=$1 v=$2 rep=$3 testid t0 t1 st=ok j
  testid="r5-${part}-${v}-n${rep}"
  log "  $testid"
  start_nodes "$v"
  sleep "$GAP"   # the bucket is full (it refills to burst in burst / rate = 1 s)
  if [ "$part" = C ]; then
    ( sleep "$KILL_AT"; p=$(listener_pid "${ports[1]}"); [ -n "$p" ] && kill -KILL "$p" && date +%s%3N >"$OUT/kill-$testid.ms" ) &
    KILLER_PID=$!
  fi
  t0=$(date +%s)
  run_k6 "$v" "$part" "$testid" || st=FAILED   # k6 exits non-zero on 429 thresholds / the dead node: expected
  t1=$(date +%s)
  [ -n "$KILLER_PID" ] && { wait "$KILLER_PID" 2>/dev/null || true; KILLER_PID=""; }
  record "$testid" "measured-$part" "$t0" "$t1" "$st"
  sleep 3   # one more scrape before the window is read
  j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
  if [ -n "$j" ]; then
    collect_after_run "$t0" "$t1" "$j"
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase "measured-$part" --rate "$RATE" \
      --var "part=$part" --var "variant=$v" --ok-code 202 --fail-code 429 --err-limit-pct 100 "${EXTRAS[@]}" --out "$SUMMARY_TSV" \
      || log "WARN: analyze.py failed for $testid"
  fi
  stop_nodes
}

# ---- 8. Main -------------------------------------------------------------------------
preflight
mkdir -p "$OUT"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
env_snapshot

if has A; then
  log "A: Redis ceiling (redis-benchmark inside ep-redis)"
  t0=$(date +%s); probe; record "r5-A-probe" probe "$t0" "$(date +%s)" ok
fi
if has B || has C; then
  seed_tenant; . "$KEYS_FILE"
  for rep in $(seq 1 "$REPEATS"); do
    if has B; then for v in $(rotate $((rep - 1)) $VARIANTS); do one_run B "$v" "$rep"; done; fi
    if has C; then for v in $(rotate $((rep - 1)) $DEATH_VARIANTS); do one_run C "$v" "$rep"; done; fi
  done
fi

[ -s "$SUMMARY_TSV" ] && python3 "$ANALYZE" table "$SUMMARY_TSV"
log "done. probe: $PROBE_TSV; zoom Grafana to the windows in $RUNS_TSV."
