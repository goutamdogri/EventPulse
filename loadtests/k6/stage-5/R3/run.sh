#!/usr/bin/env bash
# R3 Redis failure and failover: kill the Redis primary under load, once per limiter failure policy.
# ONE command runs the whole experiment:  ./run.sh
#
# Every run: a fresh ingest-api on :$PORT that follows Sentinel (REDIS_MODE=sentinel) with
# LIMITER_FAILURE_POLICY=<policy>, two tenants under steady load (k6, $DURATION):
#   r3_hot   limit HOT_LIMIT/s, burst HOT_BURST, sends HOT_RPS (4x its limit: the bucket is always empty, so every
#            extra admission is visible)
#   r3_good  limit 100/s, sends GOOD_RPS (well within): "is ingest still available for a tenant who did nothing?"
# At KILL_AT the CURRENT primary of ep-main is killed (docker kill = SIGKILL, no goodbye). Sentinel notices after
# down-after-milliseconds (3000) and promotes the replica. At RESTORE_AT the killed container is started again (it
# comes back as a replica). A light poller reads the node's /metrics and Sentinel's answer every POLL_S seconds into
# timeline-<testid>.tsv: when the decisions left Redis, when Sentinel promoted, when they came back to Redis.
# Between runs it waits until the restarted node is a healthy replica again, so the next kill has someone to promote.
# At the end it fails back so ep-redis (:6379) is the primary again (services with REDIS_MODE=standalone need that).
#
# Usage:  DRY_RUN=1 ./run.sh                                     the plan; runs nothing
#         REPEATS=1 POLICIES=local RESULTS_NAME=r3-trial ./run.sh     plumbing trial (never quoted)
#         ./run.sh                                               the full experiment (about 25 min)
set -euo pipefail

# ---- 1. Settings ----------------------------------------------------------------
EXP_ID="R3"
RESULTS_NAME="${RESULTS_NAME:-r3-$(date +%Y%m%d-%H%M)}"
POLICIES="${POLICIES:-open closed local}"
REPEATS="${REPEATS:-3}"
DURATION="${DURATION:-105s}"
KILL_AT="${KILL_AT:-30}"          # seconds after k6 starts
RESTORE_AT="${RESTORE_AT:-75}"    # the killed container is started again (as a replica)
FAULT_WINDOW="${FAULT_WINDOW:-15}" # k6 tags requests in [KILL_AT, KILL_AT + 15 s) window=fault (detection + promotion + reconnect)
HOT_LIMIT="${HOT_LIMIT:-50}"; HOT_BURST="${HOT_BURST:-100}"; HOT_RPS="${HOT_RPS:-200}"
GOOD_LIMIT="${GOOD_LIMIT:-100}"; GOOD_RPS="${GOOD_RPS:-20}"
EXPECTED_NODES="${EXPECTED_NODES:-1}"   # LIMITER_EXPECTED_NODES: one node here, so the local fallback gets the full limit
POLL_S="${POLL_S:-0.25}"
REPLICA_WAIT="${REPLICA_WAIT:-120}"     # max seconds to wait for the restarted node to be a synced replica
PORT="${PORT:-8001}"
SERVER_CPUS="${SERVER_CPUS:-0,6}"
GAP="${GAP:-5}"
ADMIN_URL="${ADMIN_URL:-http://localhost:8020}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
DRY_RUN="${DRY_RUN:-0}"

BASE_URL="http://localhost:$PORT"
ROUTE="/healthz"

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
RUNNER="$K6_DIR/runner.sh"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY_TSV="$OUT/summary.tsv"
KEYS_FILE="$REPO/.run/r3-tenants.env"
REDIS_SH="$REPO/scripts/redis.sh"
SENTINEL=ep-redis-sentinel-1
SERVER_CMD='taskset -c "$SERVER_CPUS" node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js'

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[r3 %(%H:%M:%S)T] %s\n' -1 "$*"; }
secs() { case "$1" in *m) echo $(( ${1%m} * 60 ));; *s) echo "${1%s}";; *) echo "$1";; esac; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
now_ms() { date +%s%3N; }

# ---- 3. Plan -------------------------------------------------------------------
n_pol=$(wc -w <<<"$POLICIES")
total_s=$(( REPEATS * n_pol * ($(secs "$DURATION") + 15 + GAP + 40) ))   # 40 s: typical wait for the replica resync
log "R3 plan: policies [$POLICIES] x $REPEATS repeats, $DURATION each; kill the primary at ${KILL_AT}s, restart it at ${RESTORE_AT}s"
log "  r3_hot: $HOT_RPS req/s vs limit $HOT_LIMIT (burst $HOT_BURST); r3_good: $GOOD_RPS req/s vs limit $GOOD_LIMIT; LIMITER_EXPECTED_NODES=$EXPECTED_NODES"
log "  about $(( total_s / 60 )) min (the replica resync between runs varies); results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  for rep in $(seq 1 "$REPEATS"); do log "  rep $rep order: $(rotate $((rep - 1)) $POLICIES)"; done
  log "DRY_RUN=1: nothing was started, killed or measured"
  exit 0
fi

# ---- 4. Helpers --------------------------------------------------------------------
prom() {
  curl -fsS --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode "query=$1" --data-urlencode "time=$2" 2>/dev/null \
    | jq -r '.data.result[0].value[1] // empty' 2>/dev/null | awk '{ if ($1 == "NaN") print ""; else printf "%.4g", $1 }'
}
primary_host() { docker exec "$SENTINEL" redis-cli -p 26379 sentinel get-master-addr-by-name ep-main 2>/dev/null | head -1; }
container_of() { case "$1" in redis) echo ep-redis ;; redis-replica) echo ep-redis-replica ;; *) echo "" ;; esac; }
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

# the replica is "healthy" when Sentinel lists exactly one replica, without s_down/disconnected flags, link ok
replica_healthy() {
  docker exec "$SENTINEL" redis-cli -p 26379 sentinel replicas ep-main 2>/dev/null | paste - - \
    | awk '$1 == "flags" { f = $2 } $1 == "master-link-status" { l = $2 } END { exit !(f == "slave" && l == "ok") }'
}
wait_replica() {
  local deadline=$((SECONDS + REPLICA_WAIT))
  until replica_healthy; do
    [ "$SECONDS" -ge "$deadline" ] && { log "WARN: no healthy replica after ${REPLICA_WAIT}s (scripts/redis.sh info)"; return 1; }
    sleep 1
  done
}

preflight() {
  for c in node jq curl python3 taskset ss k6 docker; do command -v "$c" >/dev/null || die "'$c' not found"; done
  [ -x "$RUNNER" ] || die "$RUNNER missing or not executable"
  [ -x "$REDIS_SH" ] || die "$REDIS_SH missing"
  [ -f "$REPO/services/ingest-api/dist/main.js" ] || die "ingest-api is not built: pnpm --filter ingest-api build"
  [ -z "$(ss -Htln "( sport = :$PORT )")" ] || die "something already listens on :$PORT"
  for c in ep-redis ep-redis-replica ep-redis-sentinel-1 ep-redis-sentinel-2 ep-redis-sentinel-3; do
    docker inspect -f '{{.State.Running}}' "$c" 2>/dev/null | grep -q true || die "$c is not running (make infra-up)"
  done
  [ -n "$(container_of "$(primary_host)")" ] || die "Sentinel does not answer with a primary (scripts/redis.sh info)"
  replica_healthy || die "ep-main has no healthy replica: a kill would have nobody to promote (scripts/redis.sh info)"
  curl -fsS --max-time 3 "$ADMIN_URL/healthz" >/dev/null || die "admin-api not reachable at $ADMIN_URL (make up)"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null || log "WARN: Prometheus not ready: no dashboard data and no CPU columns"
}

env_snapshot() {
  {
    echo "experiment: $EXP_ID   date: $(date -Is)"
    echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
    echo "kernel: $(uname -r)   cpus: $(nproc)   node: $(node -v)   k6: $(k6 version 2>/dev/null | head -1)"
    echo "ingest-api :$PORT pinned to $SERVER_CPUS, REDIS_MODE=sentinel, LIMITER_EXPECTED_NODES=$EXPECTED_NODES; k6 pinned to ${K6_CPUS:-runner.sh default}"
    echo "settings: POLICIES=[$POLICIES] REPEATS=$REPEATS DURATION=$DURATION KILL_AT=$KILL_AT RESTORE_AT=$RESTORE_AT FAULT_WINDOW=$FAULT_WINDOW POLL_S=$POLL_S"
    echo "tenants: hot limit $HOT_LIMIT burst $HOT_BURST sends $HOT_RPS; good limit $GOOD_LIMIT sends $GOOD_RPS"
    echo "sentinel: $(grep -h 'down-after\|failover-timeout' "$REPO/infra/compose/redis/sentinel.conf" | tr '\n' ' ')"
    echo "redis: $(docker exec ep-redis redis-cli INFO server 2>/dev/null | grep -m1 redis_version | tr -d '\r')"
    echo "ep-main at start: primary $(primary_host)"
  } > "$OUT/env.txt"
}

seed_tenants() (
  # subshell: the .env files set PORT (admin-api's) and must not leak into this script
  set -a; . "$REPO/infra/compose/.env"; . "$REPO/services/admin-api/.env"; set +a
  : "${ADMIN_API_KEY:?ADMIN_API_KEY (services/admin-api/.env)}"
  docker exec ep-postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -qc "INSERT INTO tenants (tenant_id, name) VALUES ('r3_hot','r3_hot'),('r3_good','r3_good') ON CONFLICT DO NOTHING"
  admin() { curl -fsS -X "$1" "$ADMIN_URL$2" -H "Authorization: Bearer $ADMIN_API_KEY" -H 'content-type: application/json' ${3:+-d "$3"}; }
  limits() { printf '{"rate_per_s":%s,"burst":%s,"max_payload_bytes":4096,"max_inflight":256,"action_rate_per_min":60,"action_concurrency":4,"max_rules":100}' "$1" "$2"; }
  admin PUT /v1/admin/tenants/r3_hot/limits "$(limits "$HOT_LIMIT" "$HOT_BURST")" >/dev/null
  admin PUT /v1/admin/tenants/r3_good/limits "$(limits "$GOOD_LIMIT" $((GOOD_LIMIT * 2)))" >/dev/null
  mkdir -p "$(dirname "$KEYS_FILE")"
  { echo "R3_HOT_KEY=$(admin POST /v1/admin/tenants/r3_hot/api-keys '{"label":"r3"}' | jq -r .api_key)"
    echo "R3_GOOD_KEY=$(admin POST /v1/admin/tenants/r3_good/api-keys '{"label":"r3"}' | jq -r .api_key)"; } >"$KEYS_FILE"
)

# ---- 5. Server -------------------------------------------------------------------
SERVER_PID=""; LAUNCH_PID=""; POLLER_PID=""; ffpid=""
listener_pid() { ss -Htlnp "( sport = :$PORT )" 2>/dev/null | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2 || true; }
start_server() {   # start_server <policy>
  stop_server
  # REDIS_MODE=sentinel: the client asks the sentinels for the primary and follows a failover. The rest of the
  # REDIS_* settings are the defaults (sentinels localhost:26379-26381, NAT map to localhost:6379/6380).
  env AUTH_SOURCE=postgres LIMITER_FAILURE_POLICY="$1" LIMITER_EXPECTED_NODES="$EXPECTED_NODES" REDIS_MODE=sentinel \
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
  SERVER_PID=""; LAUNCH_PID=""
  return 0
}

# ---- 6. Timeline poller (light: one /metrics GET and one Sentinel question per POLL_S) ----
# Columns: ms, sentinel's primary, cumulative decisions by source (redis / local / failopen), limiter fallbacks
# (all policies, closed included), breaker state (0 closed, 1 half-open, 2 open), idempotency fail_open count.
poller() {   # poller <file>
  printf 'ms\tprimary\tsrc_redis\tsrc_local\tsrc_failopen\tfallbacks\tbreaker\tidem_fail_open\n' >"$1"
  while :; do
    local m p
    m=$(curl -fsS --max-time 1 "$BASE_URL/metrics" 2>/dev/null || true)
    p=$(primary_host || true)
    awk -v ms="$(now_ms)" -v p="${p:--}" '
      /^ep_ratelimit_decisions_total\{/ { if ($0 ~ /source="redis"/) r += $NF; else if ($0 ~ /source="local"/) l += $NF; else if ($0 ~ /source="failopen"/) o += $NF }
      /^ep_ratelimit_fallback_total\{/ { f += $NF }
      /^ep_ratelimit_breaker_state\{/ { b = $NF }
      /^ep_idem_requests_total\{.*result="fail_open"/ { i += $NF }
      END { printf "%s\t%s\t%d\t%d\t%d\t%d\t%s\t%d\n", ms, p, r, l, o, f, (b == "" ? "-" : b), i }' <<<"$m" >>"$1"
    sleep "$POLL_S"
  done
}

cleanup() {
  [ -n "$POLLER_PID" ] && kill "$POLLER_PID" 2>/dev/null || true
  # never leave a Redis node killed behind: the fault runs in a background subshell, so the victim is read back from
  # the fault-*.env files it wrote (an interrupt between the kill and the restart leaves one stopped)
  [ -n "${ffpid:-}" ] && kill "$ffpid" 2>/dev/null || true
  local f v
  for f in "$OUT"/fault-*.env; do
    [ -f "$f" ] || continue
    v=$(. "$f"; echo "${VICTIM:-}")
    if [ -n "$v" ] && [ "$(docker inspect -f '{{.State.Running}}' "$v" 2>/dev/null)" != true ]; then
      log "restarting $v (left stopped by an interrupted run)"; docker start "$v" >/dev/null || true
    fi
  done
  stop_server
}
trap cleanup EXIT

# ---- 7. One run ----------------------------------------------------------------------
run_k6() {   # run_k6 <policy> <testid>
  ( cd "$K6_DIR" && env RESULTS_NAME="$RESULTS_NAME" RESULTS_ROOT="$HERE/results" LABEL="$2" REPS=1 \
      SCRIPT="stage-5/R3/script.js" ROUTE="$ROUTE" BASE_URL="$BASE_URL" POLICY="$1" PHASE=measured \
      DURATION="$DURATION" KILL_AT="$KILL_AT" FAULT_WINDOW="$FAULT_WINDOW" HOT_RPS="$HOT_RPS" GOOD_RPS="$GOOD_RPS" \
      R3_HOT_KEY="$R3_HOT_KEY" R3_GOOD_KEY="$R3_GOOD_KEY" ./runner.sh )
}

fault() {   # in the background: kill the primary at KILL_AT, start it again at RESTORE_AT; writes fault-<testid>.env
  local t0=$1 f=$2 victim from
  sleep "$KILL_AT"
  from=$(primary_host); victim=$(container_of "$from")
  echo "KILL_MS=$(now_ms)" >"$f"; echo "VICTIM=$victim" >>"$f"; echo "FROM=$from" >>"$f"
  docker kill "$victim" >/dev/null
  sleep $(( RESTORE_AT - KILL_AT ))
  echo "RESTORE_MS=$(now_ms)" >>"$f"
  docker start "$victim" >/dev/null
}

# From the timeline: when Sentinel named a new primary, when decisions stopped coming from Redis, when they came back.
EXTRAS=()
collect_after_run() {   # collect_after_run <timeline> <fault env> <lap json> <t0> <t1>
  local tl=$1 j=$3 t0=$4 t1=$5 KILL_MS FROM promo away back
  . "$2"
  promo=$(awk -F'\t' -v k="$KILL_MS" -v from="$FROM" 'NR > 1 && $1 >= k && $2 != from && $2 != "-" { print $1 - k; exit }' "$tl")
  # "away": first poll after the kill where Redis decisions stopped growing; "back": first poll after that where
  # they grow again (the limiter is on the new primary)
  read -r away back < <(awk -F'\t' -v k="$KILL_MS" 'NR > 1 { if (prev != "" && $1 >= k) { d = $3 - prev; if (away == "" && d == 0) away = $1 - k; else if (away != "" && back == "" && d > 0) back = $1 - k } prev = $3 }
      END { print (away == "" ? "-" : away), (back == "" ? "-" : back) }' "$tl")
  cnt() { jq -r --arg m "$1" '.metrics[$m].count // 0' "$j"; }
  p99() { jq -r --arg m "$1" '.metrics[$m]["p(99)"] // empty' "$j" | awk '{ printf "%.1f", $1 }'; }
  local dur hot202 ideal
  dur=$(secs "$DURATION"); hot202=$(cnt 'r3_status{tenant:hot,s:202}')
  ideal=$(( HOT_BURST + HOT_LIMIT * dur ))   # a perfect token bucket over the whole run, with the hot tenant always above its limit
  EXTRAS=(
    --extra "promotion_ms=${promo:--}"
    --extra "redis_away_ms=$away"
    --extra "redis_back_ms=$back"
    --extra "hot_202=$hot202"
    --extra "hot_excess=$(( hot202 - ideal ))"
    --extra "hot_202_fault=$(cnt 'r3_status{tenant:hot,s:202,window:fault}')"
    --extra "hot_503=$(cnt 'r3_status{tenant:hot,s:503}')"
    --extra "good_202=$(cnt 'r3_status{tenant:good,s:202}')"
    --extra "good_not202=$(( $(cnt 'r3_status{tenant:good}') - $(cnt 'r3_status{tenant:good,s:202}') ))"
    --extra "good_p99_fault_ms=$(p99 'http_req_duration{tenant:good,window:fault}')"
    --extra "good_p99_pre_ms=$(p99 'http_req_duration{tenant:good,window:pre}')"
    --extra "fallbacks=$(awk -F'\t' 'NR == 2 { a = $6 } { z = $6 } END { print z - a }' "$tl")"
    --extra "idem_fail_open=$(awk -F'\t' 'NR == 2 { a = $8 } { z = $8 } END { print z - a }' "$tl")"
  )
}

# ---- 8. Main ------------------------------------------------------------------------
preflight
mkdir -p "$OUT"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
env_snapshot
seed_tenants
. "$KEYS_FILE"

for rep in $(seq 1 "$REPEATS"); do
  for pol in $(rotate $((rep - 1)) $POLICIES); do
    testid="r3-${pol}-n${rep}"
    log "rep $rep policy $pol ($testid): primary is $(primary_host)"
    wait_replica || log "WARN: $testid starts without a healthy replica (mark it)"
    start_server "$pol"
    sleep "$GAP"
    tl="$OUT/timeline-$testid.tsv"; ff="$OUT/fault-$testid.env"
    poller "$tl" & POLLER_PID=$!
    t0=$(date +%s); st=ok
    fault "$t0" "$ff" & ffpid=$!
    run_k6 "$pol" "$testid" || { st=FAILED; log "!! $testid: k6 failed (dropped iterations?) - see manifest.md"; }
    wait "$ffpid" || st=FAILED; ffpid=""
    t1=$(date +%s)
    kill "$POLLER_PID" 2>/dev/null; POLLER_PID=""
    record "$testid" measured "$t0" "$t1" "$st"
    j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
    if [ -n "$j" ]; then
      collect_after_run "$tl" "$ff" "$j" "$t0" "$t1"
      # 429 and 503 are outcomes here, not failures of the run: --err-limit-pct 100
      python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$(( HOT_RPS + GOOD_RPS ))" \
        --var "policy=$pol" --ok-code 202 --fail-code 429 --err-limit-pct 100 "${EXTRAS[@]}" --out "$SUMMARY_TSV" \
        || log "WARN: analyze.py failed for $testid"
    fi
    stop_server
  done
done

log "waiting for the replica, then failing back so ep-redis (:6379) is the primary again"
wait_replica || true
"$REDIS_SH" failback || log "WARN: failback failed: run make redis-failback"
[ -s "$SUMMARY_TSV" ] && python3 "$ANALYZE" table "$SUMMARY_TSV"
log "done. Timelines: $OUT/timeline-*.tsv; zoom Grafana to the windows in $RUNS_TSV (kill = start + ${KILL_AT}s)."
