#!/usr/bin/env bash
# R2 Noisy neighbor flood: one tenant misbehaves, five well-behaved tenants keep sending. Do the others notice?
# ONE command runs the whole experiment:  ./run.sh
#
# Every run: a FRESH ingest-api on :$PORT (pinned to $SERVER_CPUS), $NORMAL_TENANTS normal tenants at $NORMAL_RPS
# req/s each for the whole $DURATION, and in the middle ($FLOOD_START for $FLOOD_DURATION) the variant's extra load:
#
#   baseline     nothing extra (limits on)                                     -> the reference p99
#   flood-off    r2_flood at FLOOD_MULTIPLIER x its limit, RATE_LIMIT_ENABLED=false  -> the harm without limits
#   flood-on     the same flood, limits on                                     -> the claim: others near baseline
#   payload      r2_heavy WITHIN its limit (HEAVY_RATE/s) with ~3.5 KB bodies  -> what a request limit does not see
#   cardinality  r2_heavy WITHIN its limit, a new event type every request     -> new processor keys per request
#
# Variants rotate between repeats (drift hits all of them). The headline numbers are the normal tenants' latency
# INSIDE the flood window (k6 tags every request with window=pre|flood|post), plus CPU, lag and state over that
# window from Prometheus.
#
# Usage:  DRY_RUN=1 ./run.sh                                 the plan and the time; runs nothing
#         REPEATS=1 VARIANTS="baseline flood-on" RESULTS_NAME=r2-trial ./run.sh     plumbing trial (never quoted)
#         ./run.sh                                           the full experiment (about 28 min)
#
# Needs: make up (Postgres, Redis, Kafka, admin-api :8020, processor, sink-clickhouse) and make monitoring-up.
# The ingest-api of `make up` on :8000 is left alone.
set -euo pipefail

# ---- 1. Settings (everything can be overridden from the environment) --------
EXP_ID="R2"
RESULTS_NAME="${RESULTS_NAME:-r2-$(date +%Y%m%d-%H%M)}"
VARIANTS="${VARIANTS:-baseline flood-off flood-on payload cardinality}"
REPEATS="${REPEATS:-3}"
DURATION="${DURATION:-90s}"             # whole run; the normal tenants send all of it
FLOOD_START="${FLOOD_START:-20s}"       # the first 20 s are the "pre" window (each run's own baseline)
FLOOD_DURATION="${FLOOD_DURATION:-60s}" # then 60 s of flood, then 10 s "post" (does it recover at once?)
NORMAL_TENANTS="${NORMAL_TENANTS:-5}"
NORMAL_RPS="${NORMAL_RPS:-40}"          # per normal tenant
NORMAL_LIMIT="${NORMAL_LIMIT:-200}"     # their rate_per_s (burst = 2 x): far above what they send
FLOOD_LIMIT="${FLOOD_LIMIT:-20}"        # r2_flood's rate_per_s = burst
FLOOD_MULTIPLIER="${FLOOD_MULTIPLIER:-50}"   # offered = 50 x 20 = 1000 req/s (the PRD's "50x its normal rate")
HEAVY_RATE="${HEAVY_RATE:-200}"         # r2_heavy's limit = burst = what it sends (exactly within its rate)
PORT="${PORT:-8001}"                    # Prometheus job eventpulse-nodejs scrapes :8000-8002
SERVER_CPUS="${SERVER_CPUS:-0,6}"
GAP="${GAP:-10}"                        # seconds between runs: Kafka and the processor catch up
ADMIN_URL="${ADMIN_URL:-http://localhost:8020}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
DRY_RUN="${DRY_RUN:-0}"

BASE_URL="http://localhost:$PORT"
ROUTE="/healthz"

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"       # loadtests/k6/stage-5/R2
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
RUNNER="$K6_DIR/runner.sh"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY_TSV="$OUT/summary.tsv"
KEYS_FILE="$REPO/.run/r2-tenants.env"   # API keys (.run/ is git-ignored)
SERVER_CMD='taskset -c "$SERVER_CPUS" node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js'

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[r2 %(%H:%M:%S)T] %s\n' -1 "$*"; }
secs() { case "$1" in *m) echo $(( ${1%m} * 60 ));; *s) echo "${1%s}";; *) echo "$1";; esac; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }

# ---- 3. Plan -------------------------------------------------------------------
n_var=$(wc -w <<<"$VARIANTS")
total_s=$(( REPEATS * n_var * ($(secs "$DURATION") + 15 + GAP) ))
log "R2 plan: variants [$VARIANTS] x $REPEATS repeats, $DURATION each (flood from $FLOOD_START for $FLOOD_DURATION)"
log "  normal: $NORMAL_TENANTS x $NORMAL_RPS req/s (limit $NORMAL_LIMIT); flood: $(( FLOOD_LIMIT * FLOOD_MULTIPLIER )) req/s vs limit $FLOOD_LIMIT; heavy: $HEAVY_RATE req/s = its limit"
log "  ingest-api :$PORT pinned to $SERVER_CPUS, k6 on ${K6_CPUS:-runner.sh default}; about $(( total_s / 60 )) min; results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  for rep in $(seq 1 "$REPEATS"); do log "  rep $rep order: $(rotate $((rep - 1)) $VARIANTS)"; done
  log "DRY_RUN=1: nothing was started or measured"
  exit 0
fi

# ---- 4. Preflight ----------------------------------------------------------------
preflight() {
  for c in node jq curl python3 taskset ss k6; do command -v "$c" >/dev/null || die "'$c' not found"; done
  [ -x "$RUNNER" ] || die "$RUNNER missing or not executable"
  [ -f "$REPO/services/ingest-api/dist/main.js" ] || die "ingest-api is not built: pnpm --filter ingest-api build"
  [ -z "$(ss -Htln "( sport = :$PORT )")" ] || die "something already listens on :$PORT (make api-multi-stop?)"
  curl -fsS --max-time 3 "$ADMIN_URL/healthz" >/dev/null || die "admin-api not reachable at $ADMIN_URL (make up)"
  [ -f "$REPO/services/admin-api/.env" ] || die "services/admin-api/.env missing (ADMIN_API_KEY)"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null || die "Prometheus not ready at $PROM_URL (make monitoring-up): the lag and CPU columns need it"
  # the lag half of the question needs the consumers running
  [ "$(prom 'max(up{job="eventpulse-processor"})' "$(date +%s)")" = 1 ] || log "WARN: the processor is not up in Prometheus: no processor lag / state numbers"
}

env_snapshot() {
  {
    echo "experiment: $EXP_ID   date: $(date -Is)"
    echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
    echo "kernel: $(uname -r)   cpus: $(nproc)   node: $(node -v)   k6: $(k6 version 2>/dev/null | head -1)"
    echo "ingest-api :$PORT pinned to $SERVER_CPUS   k6 pinned to ${K6_CPUS:-runner.sh default (1,2,3,7,8,9)}   processor / sink / Redis / Kafka not pinned"
    echo "settings: VARIANTS=[$VARIANTS] REPEATS=$REPEATS DURATION=$DURATION FLOOD_START=$FLOOD_START FLOOD_DURATION=$FLOOD_DURATION"
    echo "tenants: NORMAL_TENANTS=$NORMAL_TENANTS NORMAL_RPS=$NORMAL_RPS NORMAL_LIMIT=$NORMAL_LIMIT FLOOD_LIMIT=$FLOOD_LIMIT FLOOD_MULTIPLIER=$FLOOD_MULTIPLIER HEAVY_RATE=$HEAVY_RATE"
    echo "events.raw partitions: $(prom 'count(kafka_topic_partition_current_offset{topic="events.raw"})' "$(date +%s)")"
  } > "$OUT/env.txt"
}

record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

prom() {   # prom <query> <eval epoch> -> one number (or empty)
  curl -fsS --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode "query=$1" --data-urlencode "time=$2" 2>/dev/null \
    | jq -r '.data.result[0].value[1] // empty' 2>/dev/null | awk '{ if ($1 == "NaN") print ""; else printf "%.4g", $1 }'
}

# ---- 5. Tenants -------------------------------------------------------------------
seed_tenants() (
  # A subshell: the .env files set PORT (admin-api's 8020) and must not leak into this script.
  # r2_n0..: normal (limit NORMAL_LIMIT, burst 2x); r2_flood: limit = burst = FLOOD_LIMIT; r2_heavy: HEAVY_RATE.
  # Same calls as scripts/seed-isolation-tenants.sh, with an extra tenant and R2's own names.
  set -a; . "$REPO/infra/compose/.env"; . "$REPO/services/admin-api/.env"; set +a
  : "${ADMIN_API_KEY:?ADMIN_API_KEY (services/admin-api/.env)}"
  tenants=(r2_flood r2_heavy); values=""; normal=()
  for i in $(seq 0 $((NORMAL_TENANTS - 1))); do tenants+=("r2_n$i"); done
  for t in "${tenants[@]}"; do values+="('$t','$t'),"; done
  docker exec ep-postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -qc "INSERT INTO tenants (tenant_id, name) VALUES ${values%,} ON CONFLICT DO NOTHING"
  admin() { curl -fsS -X "$1" "$ADMIN_URL$2" -H "Authorization: Bearer $ADMIN_API_KEY" -H 'content-type: application/json' ${3:+-d "$3"}; }
  limits() { printf '{"rate_per_s":%s,"burst":%s,"max_payload_bytes":4096,"max_inflight":64,"action_rate_per_min":60,"action_concurrency":4,"max_rules":100}' "$1" "$2"; }
  key() { admin POST "/v1/admin/tenants/$1/api-keys" '{"label":"r2"}' | jq -r .api_key; }
  admin PUT /v1/admin/tenants/r2_flood/limits "$(limits "$FLOOD_LIMIT" "$FLOOD_LIMIT")" >/dev/null
  admin PUT /v1/admin/tenants/r2_heavy/limits "$(limits "$HEAVY_RATE" "$HEAVY_RATE")" >/dev/null
  for i in $(seq 0 $((NORMAL_TENANTS - 1))); do
    admin PUT "/v1/admin/tenants/r2_n$i/limits" "$(limits "$NORMAL_LIMIT" $((NORMAL_LIMIT * 2)))" >/dev/null
    normal+=("$(key "r2_n$i")")
  done
  mkdir -p "$(dirname "$KEYS_FILE")"
  { echo "R2_NORMAL_KEYS=$(IFS=,; echo "${normal[*]}")"; echo "R2_FLOOD_KEY=$(key r2_flood)"; echo "R2_HEAVY_KEY=$(key r2_heavy)"; } >"$KEYS_FILE"
  echo "seeded r2_flood (limit $FLOOD_LIMIT), r2_heavy (limit $HEAVY_RATE), r2_n0..$((NORMAL_TENANTS - 1)) (limit $NORMAL_LIMIT)"
)

# ---- 6. Server lifecycle (a fresh node per run: no cache, queue or JIT state carried over) ----
SERVER_PID=""; LAUNCH_PID=""
listener_pid() { ss -Htlnp "( sport = :$PORT )" 2>/dev/null | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2 || true; }
start_server() {   # start_server <variant>
  stop_server
  local v=$1 extra=(RATE_LIMIT_ENABLED=true)
  [ "$v" = flood-off ] && extra=(RATE_LIMIT_ENABLED=false)
  # set here = wins over services/ingest-api/.env (node --env-file never overrides an existing variable)
  env "${extra[@]}" AUTH_SOURCE=postgres LIMITER_ALGORITHM=token LIMITER_MODE=direct PORT="$PORT" SERVER_CPUS="$SERVER_CPUS" \
    bash -c "cd \"$REPO\" && exec $SERVER_CMD" >>"$OUT/server-$v.out" 2>&1 &
  LAUNCH_PID=$!
  for _ in $(seq 1 40); do curl -fsS --max-time 1 "$BASE_URL/readyz" >/dev/null 2>&1 && break; sleep 0.5; done
  curl -fsS --max-time 2 "$BASE_URL/readyz" >/dev/null || die "ingest-api ($v) not ready on :$PORT (see $OUT/server-$v.out)"
  SERVER_PID=$(listener_pid)
}
stop_server() {
  local p
  for p in "$SERVER_PID" "$LAUNCH_PID"; do [ -n "$p" ] && kill -0 "$p" 2>/dev/null && kill -TERM "$p" 2>/dev/null; done
  for _ in $(seq 1 20); do [ -z "$(listener_pid)" ] && break; sleep 0.5; done
  SERVER_PID=""; LAUNCH_PID=""
  return 0
}
trap stop_server EXIT

# ---- 7. One run ------------------------------------------------------------------
run_k6() {   # run_k6 <variant> <testid>
  ( cd "$K6_DIR" && env RESULTS_NAME="$RESULTS_NAME" RESULTS_ROOT="$HERE/results" LABEL="$2" REPS=1 \
      SCRIPT="stage-5/R2/script.js" ROUTE="$ROUTE" BASE_URL="$BASE_URL" VARIANT="$1" RUN_ID="$2" PHASE=measured \
      DURATION="$DURATION" FLOOD_START="$FLOOD_START" FLOOD_DURATION="$FLOOD_DURATION" \
      NORMAL_RPS="$NORMAL_RPS" FLOOD_RPS="$(( FLOOD_LIMIT * FLOOD_MULTIPLIER ))" HEAVY_RPS="$HEAVY_RATE" \
      R2_NORMAL_KEYS="$R2_NORMAL_KEYS" R2_FLOOD_KEY="$R2_FLOOD_KEY" R2_HEAVY_KEY="$R2_HEAVY_KEY" ./runner.sh )
}

# Columns for summary.tsv: the normal tenants' latency inside the flood window (k6 sub-metrics, see script.js), and
# server-side numbers over the flood window from Prometheus. Each Prometheus column is one instant query at the
# window's end with a range = the window.
EXTRAS=()
collect_after_run() {   # collect_after_run <t0> <json>
  local t0=$1 j=$2 fs fe w inst lagq
  fs=$(( t0 + $(secs "$FLOOD_START") )); fe=$(( fs + $(secs "$FLOOD_DURATION") )); w="$(secs "$FLOOD_DURATION")s"
  inst="instance=~\".*:$PORT\""
  sub() { jq -r --arg m "$1" --arg s "$2" '.metrics[$m][$s] // empty' "$j" | awk '{ printf "%.1f", $1 }'; }
  cnt() { jq -r --arg m "$1" '.metrics[$m].count // 0' "$j"; }
  lagq='sum(ep_processor_consumer_lag{job="eventpulse-processor"})'
  EXTRAS=(
    --extra "pre_p99_ms=$(sub 'http_req_duration{class:normal,window:pre}' 'p(99)')"
    --extra "flood_p50_ms=$(sub 'http_req_duration{class:normal,window:flood}' 'p(50)')"
    --extra "flood_p99_ms=$(sub 'http_req_duration{class:normal,window:flood}' 'p(99)')"
    --extra "post_p99_ms=$(sub 'http_req_duration{class:normal,window:post}' 'p(99)')"
    --extra "normal_not202=$(cnt 'r2_normal_not202')"
    --extra "extra_202=$(cnt 'resp_202{class:extra}')"
    --extra "extra_429=$(cnt 'resp_429{class:extra}')"
    --extra "api_cpu_pct=$(prom "100 * rate(process_cpu_seconds_total{job=\"eventpulse-nodejs\",$inst}[$w])" "$fe")"
    --extra "redis_cpu_pct=$(prom "100 * (rate(redis_cpu_user_seconds_total{job=\"redis\",instance=\"redis-exporter:9121\"}[$w]) + rate(redis_cpu_sys_seconds_total{job=\"redis\",instance=\"redis-exporter:9121\"}[$w]))" "$fe")"
    --extra "proc_cpu_pct=$(prom "100 * sum(rate(process_cpu_seconds_total{job=\"eventpulse-processor\"}[$w]))" "$fe")"
    --extra "hot_partition_events=$(prom "max(increase(kafka_topic_partition_current_offset{topic=\"events.raw\"}[$w]))" "$fe")"
    --extra "kafka_kb_s=$(prom "rate(ep_kafka_client_tx_bytes_total{job=\"eventpulse-nodejs\",$inst}[$w]) / 1000" "$fe")"
    --extra "proc_lag_max=$(prom "max_over_time(${lagq}[$((fe - t0 + 10))s:1s])" "$((fe + 10))")"
    --extra "proc_state_max=$(prom "max_over_time(sum(ep_processor_state_entries{job=\"eventpulse-processor\"})[$w:1s])" "$fe")"
    --extra "queue_top_share_max=$(prom "max_over_time(max(ep_ingest_queue_top_tenant_share{job=\"eventpulse-nodejs\",$inst})[$w:1s])" "$fe")"
  )
}

# ---- 8. Main ----------------------------------------------------------------------
preflight
mkdir -p "$OUT"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
env_snapshot
seed_tenants
. "$KEYS_FILE"

for rep in $(seq 1 "$REPEATS"); do
  for v in $(rotate $((rep - 1)) $VARIANTS); do
    testid="r2-${v}-n${rep}"
    log "rep $rep variant $v ($testid)"
    start_server "$v"
    sleep "$GAP"   # the previous run's events drain through the processor before this one starts
    t0=$(date +%s); st=ok
    run_k6 "$v" "$testid" || { st=FAILED; log "!! $testid failed: check its manifest.md (dropped iterations?)"; }
    t1=$(date +%s)
    record "$testid" measured "$t0" "$t1" "$st"
    sleep 12   # lag drain after the flood shows in proc_lag_max (window end + 10 s), and one more scrape
    j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
    if [ -n "$j" ]; then
      collect_after_run "$t0" "$j"
      # 429s of the flood tenant are the expected outcome: --err-limit-pct 100 keeps the verdict about latency
      python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$(( NORMAL_TENANTS * NORMAL_RPS ))" \
        --var "variant=$v" --ok-code 202 --fail-code 429 --err-limit-pct 100 "${EXTRAS[@]}" --out "$SUMMARY_TSV" \
        || log "WARN: analyze.py failed for $testid"
    else
      log "WARN: no k6 summary for $testid"
    fi
    stop_server
  done
done

[ -s "$SUMMARY_TSV" ] && python3 "$ANALYZE" table "$SUMMARY_TSV"
log "done. Zoom Grafana to the windows in $RUNS_TSV (flood = start + $FLOOD_START .. + $(( $(secs "$FLOOD_START") + $(secs "$FLOOD_DURATION") ))s)."
