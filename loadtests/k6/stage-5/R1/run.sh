#!/usr/bin/env bash
# R1 Limiter algorithm comparison: fixed window, sliding window counter, token bucket, sliding log.
# ONE command runs the whole experiment:  ./run.sh
#
# Two parts, each answering a different half of the question:
#   A. bench  The limiters alone, against Redis (tools/limiter-bench, database 15). The bench knows the exact send
#             time of every request, so this is where accuracy is measured: admitted vs the ideal, the most
#             admitted by one tenant in any 1 s, Redis commands and CPU per request, bytes per tenant, call latency.
#             Configs per repeat (every algorithm gets the same arrivals; the order rotates between repeats):
#               bursty-aligned    1 s on at 4 x the limit, 1 s off; bursts start on a window edge
#               bursty-straddle   the same, started 500 ms after the edge: every burst covers two windows
#               boundary          `limit` requests 1 ms before and 1 ms after every edge (the textbook 2x case)
#               mem-<limit>       steady traffic at 1.5 x the limit, limits 10 / 100 / 1000: memory per tenant
#   B. http   The same idea through the real request path: a separate ingest-api on :$PORT, restarted for every
#             variant (LIMITER_ALGORITHM=fixed | sliding | token | sliding-log, and off = RATE_LIMIT_ENABLED=false
#             as the baseline). k6 sends the straddling square wave for $TENANTS seeded tenants (r1_t0..). This
#             gives the added latency inside a request (ep_ingest_limit_check_duration_seconds vs off) and the
#             admitted count per burst as a client sees it.
#
# Usage:  DRY_RUN=1 ./run.sh                                     the plan and the time; runs nothing
#         REPEATS=1 RESULTS_NAME=r1-trial ./run.sh               plumbing trial (never quoted)
#         PARTS=bench ./run.sh   /  PARTS=http ./run.sh          one part only
#         ./run.sh                                               the full experiment (about 40 min)
#
# Needs: the pipeline up (make up: Postgres, Redis ep-main, Kafka, admin-api on :8020) and monitoring
# (make monitoring-up). The ingest-api that `make up` runs on :8000 is left alone; R1 starts its own on :$PORT.
set -euo pipefail

# ---- 1. Settings (everything can be overridden from the environment) --------
EXP_ID="R1"
RESULTS_NAME="${RESULTS_NAME:-r1-$(date +%Y%m%d-%H%M)}"
PARTS="${PARTS:-bench http}"
REPEATS="${REPEATS:-3}"                               # >= 3 so I can report median and range
ALGORITHMS="${ALGORITHMS:-fixed sliding token sliding-log}"
LIMIT="${LIMIT:-50}"                                  # rate_per_s of every tenant; burst = LIMIT (same number for all four)
FACTOR="${FACTOR:-2}"                                 # mean offered load / limit (the square wave peaks at 2 x FACTOR)
OFFSET_MS="${OFFSET_MS:-500}"                         # where bursts start after a wall-clock second (straddle case)
# A. bench
BENCH_TENANTS="${BENCH_TENANTS:-100}"
BENCH_DURATION="${BENCH_DURATION:-20s}"
BENCH_CONCURRENCY="${BENCH_CONCURRENCY:-64}"
MEM_LIMITS="${MEM_LIMITS:-10 100 1000}"
MEM_DURATION="${MEM_DURATION:-10s}"
BENCH_REDIS_URL="${BENCH_REDIS_URL:-redis://localhost:6379/15}"   # the bench's own database; it deletes its keys after
# B. http
HTTP_VARIANTS="${HTTP_VARIANTS:-fixed sliding token sliding-log off}"
TENANTS="${TENANTS:-10}"
HTTP_DURATION="${HTTP_DURATION:-60s}"                 # must be a whole number of 2 s cycles
PORT="${PORT:-8001}"                                  # Prometheus job eventpulse-nodejs scrapes :8000-8002
SERVER_CPUS="${SERVER_CPUS:-0,6}"
GAP="${GAP:-10}"                                      # seconds between runs: buckets refill, windows expire
ADMIN_URL="${ADMIN_URL:-http://localhost:8020}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
DRY_RUN="${DRY_RUN:-0}"

BASE_URL="http://localhost:$PORT"
ROUTE="/healthz"

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"       # loadtests/k6/stage-5/R1
STAGE_DIR="$(dirname "$HERE")"
K6_DIR="$(dirname "$STAGE_DIR")"                            # runner.sh and analyze.py, shared by every stage
REPO="$(cd "$K6_DIR/../.." && pwd)"
RUNNER="$K6_DIR/runner.sh"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY_TSV="$OUT/summary.tsv"                              # B: one row per http run (analyze.py)
BENCH_TSV="$OUT/bench.tsv"                                  # A: one row per (repeat, config, algorithm)
KEYS_FILE="$REPO/.run/r1-tenants.env"                       # API keys of r1_t* (.run/ is git-ignored)
SERVER_CMD='taskset -c "$SERVER_CPUS" node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js'
BENCH="node $REPO/tools/limiter-bench/src/cli.ts"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[r1 %(%H:%M:%S)T] %s\n' -1 "$*"; }
secs() { case "$1" in *m) echo $(( ${1%m} * 60 ));; *s) echo "${1%s}";; *) echo "$1";; esac; }
# rotate "a b c d" by n: repeat 2 starts with b, repeat 3 with c (drift hits every algorithm equally)
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
has_part() { [[ " $PARTS " == *" $1 "* ]]; }

# ---- 3. Plan -------------------------------------------------------------------
n_alg=$(wc -w <<<"$ALGORITHMS"); n_mem=$(wc -w <<<"$MEM_LIMITS"); n_var=$(wc -w <<<"$HTTP_VARIANTS")
bench_s=$(( REPEATS * n_alg * (3 * ($(secs "$BENCH_DURATION") + 2) + n_mem * ($(secs "$MEM_DURATION") + 2)) ))
http_s=$(( REPEATS * n_var * ($(secs "$HTTP_DURATION") + 15 + GAP) ))
total_s=0; has_part bench && total_s=$(( total_s + bench_s )); has_part http && total_s=$(( total_s + http_s ))
plan() {
  log "R1 plan: parts [$PARTS], $REPEATS repeats, limit $LIMIT/s (burst $LIMIT), offered $FACTOR x the limit on average"
  if has_part bench; then
    log "  A bench: algorithms [$ALGORITHMS], $BENCH_TENANTS tenants, $BENCH_DURATION per config: bursty-aligned, bursty-straddle (+${OFFSET_MS} ms), boundary; mem at limits [$MEM_LIMITS] ($MEM_DURATION): about $(( bench_s / 60 )) min"
  fi
  if has_part http; then
    log "  B http: variants [$HTTP_VARIANTS], $TENANTS tenants, $HTTP_DURATION each, peak $(( TENANTS * LIMIT * FACTOR * 2 )) req/s, ingest-api on :$PORT pinned to $SERVER_CPUS: about $(( http_s / 60 )) min"
  fi
  log "  total: about $(( total_s / 60 )) min. Results: $OUT"
}

if [ "$DRY_RUN" = 1 ]; then
  plan
  for rep in $(seq 1 "$REPEATS"); do
    has_part bench && log "  rep $rep bench order: $(rotate $((rep - 1)) $ALGORITHMS)"
    has_part http && log "  rep $rep http order:  $(rotate $((rep - 1)) $HTTP_VARIANTS)"
  done
  log "DRY_RUN=1: nothing was started or measured"
  exit 0
fi

# ---- 4. Preflight ----------------------------------------------------------------
preflight() {
  for c in node jq curl python3 taskset ss; do command -v "$c" >/dev/null || die "'$c' not found"; done
  [ $(( $(secs "$HTTP_DURATION") % 2 )) -eq 0 ] || die "HTTP_DURATION must be a whole number of 2 s cycles"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null || log "WARN: Prometheus not ready at $PROM_URL: no dashboard data, no Redis columns (make monitoring-up)"
  if has_part http; then
    command -v k6 >/dev/null || die "k6 not found"
    [ -x "$RUNNER" ] || die "$RUNNER missing or not executable"
    [ -f "$REPO/services/ingest-api/dist/main.js" ] || die "ingest-api is not built: pnpm --filter ingest-api build"
    [ -z "$(ss -Htln "( sport = :$PORT )")" ] || die "something already listens on :$PORT (make api-multi-stop?)"
    curl -fsS --max-time 3 "$ADMIN_URL/healthz" >/dev/null || die "admin-api not reachable at $ADMIN_URL (make up)"
    [ -f "$REPO/services/admin-api/.env" ] || die "services/admin-api/.env missing (ADMIN_API_KEY)"
  fi
  if has_part bench; then
    [ -d "$REPO/packages/ratelimit/dist" ] || die "packages/ratelimit is not built: pnpm --filter @eventpulse/ratelimit build"
  fi
}

env_snapshot() {
  {
    echo "experiment: $EXP_ID   date: $(date -Is)"
    echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
    echo "kernel: $(uname -r)   cpus: $(nproc)   node: $(node -v)   k6: $(k6 version 2>/dev/null | head -1)"
    echo "ingest-api :$PORT pinned to $SERVER_CPUS   k6 pinned to ${K6_CPUS:-runner.sh default (1,2,3,7,8,9)}   bench not pinned"
    echo "settings: PARTS=[$PARTS] REPEATS=$REPEATS ALGORITHMS=[$ALGORITHMS] LIMIT=$LIMIT FACTOR=$FACTOR OFFSET_MS=$OFFSET_MS"
    echo "bench: TENANTS=$BENCH_TENANTS DURATION=$BENCH_DURATION CONCURRENCY=$BENCH_CONCURRENCY MEM_LIMITS=[$MEM_LIMITS] MEM_DURATION=$MEM_DURATION"
    echo "http: VARIANTS=[$HTTP_VARIANTS] TENANTS=$TENANTS DURATION=$HTTP_DURATION GAP=$GAP"
    echo "redis: $(docker exec ep-redis redis-cli INFO server 2>/dev/null | grep -m1 redis_version | tr -d '\r' || echo 'version n/a')"
  } > "$OUT/env.txt"
}

record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }   # testid phase start end status

# ---- 5. Part A: the bench ----------------------------------------------------------
# One bench call = every algorithm in turn on the same arrivals. Its JSON is flattened to bench.tsv rows.
bench_row() {   # bench_row <rep> <config> <json>
  jq -r --arg rep "$1" --arg cfg "$2" '
    .options as $o | .results[] |
    [$rep, $cfg, $o.pattern, ($o.offsetMs // 0), $o.ratePerS, $o.tenants, .algorithm, .requests,
     .accuracy.admitted, .accuracy.idealSlidingLog, .accuracy.idealTokenBucket, .accuracy.errorVsSlidingLog,
     .accuracy.maxIn1s, .redis.scriptsPerRequest, .redis.commandsPerRequest, .redis.cpuMsPer1kRequests,
     .memory.bytesPerTenant, .latencyMs.p50, .latencyMs.p99, .latencyMs.p999, .scheduleLagMs.p99] | @tsv' "$3" >>"$BENCH_TSV"
}
bench_call() {  # bench_call <rep> <config> <algorithms csv> <bench args...>
  local rep=$1 cfg=$2 algs=$3; shift 3
  local id="r1-bench-${cfg}-n${rep}" json="$OUT/bench/${cfg}-n${rep}.json" t0 st=ok
  log "bench rep $rep $cfg ($algs)"
  t0=$(date +%s)
  $BENCH --algorithms "$algs" --redis-url "$BENCH_REDIS_URL" --concurrency "$BENCH_CONCURRENCY" --seed "$rep" \
    --out "$json" "$@" >"$OUT/bench/${cfg}-n${rep}.md" 2>"$OUT/bench/${cfg}-n${rep}.log" || st=FAILED
  record "$id" bench "$t0" "$(date +%s)" "$st"
  [ "$st" = ok ] && bench_row "$rep" "$cfg" "$json" || log "!! $id failed: $OUT/bench/${cfg}-n${rep}.log"
}
part_bench() {
  mkdir -p "$OUT/bench"
  [ -f "$BENCH_TSV" ] || printf 'rep\tconfig\tpattern\toffset_ms\tlimit\ttenants\talgorithm\trequests\tadmitted\tideal_log\tideal_token\terr_vs_log\tmax_in_1s\tscripts_per_req\tcmds_per_req\tcpu_ms_per_1k\tbytes_per_tenant\tp50_ms\tp99_ms\tp999_ms\tlag_p99_ms\n' >"$BENCH_TSV"
  local rep algs common lim
  for rep in $(seq 1 "$REPEATS"); do
    algs=$(rotate $((rep - 1)) $ALGORITHMS | xargs | tr ' ' ',')
    common=(--tenants "$BENCH_TENANTS" --duration "$BENCH_DURATION" --rate "$LIMIT" --burst "$LIMIT" --factor "$FACTOR")
    bench_call "$rep" bursty-aligned "$algs" --pattern bursty "${common[@]}" --offset-ms 0
    bench_call "$rep" bursty-straddle "$algs" --pattern bursty "${common[@]}" --offset-ms "$OFFSET_MS"
    bench_call "$rep" boundary "$algs" --pattern boundary "${common[@]}"
    for lim in $MEM_LIMITS; do
      # fewer tenants at the high limit keeps the offered load (tenants x 1.5 x limit) within what the bench can send
      local t=$(( lim >= 1000 ? 2 : 20 ))
      bench_call "$rep" "mem-$lim" "$algs" --pattern steady --tenants "$t" --duration "$MEM_DURATION" --rate "$lim" --burst "$lim" --factor 1.5
    done
  done
}

# ---- 6. Part B: through the ingest API -----------------------------------------------
seed_tenants() (
  # A subshell ( ), not { }: the .env files below set PORT (admin-api's 8020) and must not leak into this script.
  # r1_t0..: tenants, limits (rate = burst = LIMIT) and one API key each, through the admin API (like
  # scripts/seed-isolation-tenants.sh, but with burst = rate so the four algorithms get the same numbers)
  log "seeding $TENANTS tenants r1_t* (rate $LIMIT/s, burst $LIMIT) through $ADMIN_URL"
  set -a; . "$REPO/infra/compose/.env"; . "$REPO/services/admin-api/.env"; set +a
  : "${ADMIN_API_KEY:?ADMIN_API_KEY (services/admin-api/.env)}"
  values=""; keys=()
  for i in $(seq 0 $((TENANTS - 1))); do values+="('r1_t$i','r1_t$i'),"; done
  docker exec ep-postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -qc "INSERT INTO tenants (tenant_id, name) VALUES ${values%,} ON CONFLICT DO NOTHING"
  admin() { curl -fsS -X "$1" "$ADMIN_URL$2" -H "Authorization: Bearer $ADMIN_API_KEY" -H 'content-type: application/json' ${3:+-d "$3"}; }
  for i in $(seq 0 $((TENANTS - 1))); do
    admin PUT "/v1/admin/tenants/r1_t$i/limits" \
      "{\"rate_per_s\":$LIMIT,\"burst\":$LIMIT,\"max_payload_bytes\":4096,\"max_inflight\":256,\"action_rate_per_min\":60,\"action_concurrency\":4,\"max_rules\":100}" >/dev/null
    keys+=("$(admin POST "/v1/admin/tenants/r1_t$i/api-keys" '{"label":"r1"}' | jq -r .api_key)")
  done
  mkdir -p "$(dirname "$KEYS_FILE")"
  echo "R1_KEYS=$(IFS=,; echo "${keys[*]}")" >"$KEYS_FILE"
)

SERVER_PID=""; LAUNCH_PID=""
listener_pid() { ss -Htlnp "( sport = :$PORT )" 2>/dev/null | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2 || true; }
start_server() {   # start_server <variant>
  stop_server
  local v=$1 extra=(LIMITER_ALGORITHM="$v")
  [ "$v" = off ] && extra=(RATE_LIMIT_ENABLED=false LIMITER_ALGORITHM=token)
  # environment set here wins over services/ingest-api/.env (node --env-file never overrides what is already set)
  env "${extra[@]}" AUTH_SOURCE=postgres LIMITER_MODE=direct PORT="$PORT" SERVER_CPUS="$SERVER_CPUS" \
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

warm_up() {
  # one request per tenant: fills the API key and tenant config caches, so the first burst does not pay for
  # Postgres lookups. It spends one token per tenant; the GAP afterwards refills it.
  local k
  for k in ${R1_KEYS//,/ }; do
    curl -s -o /dev/null -X POST "$BASE_URL/v1/events" -H "Authorization: Bearer $k" -H 'content-type: application/json' \
      -d "{\"event_id\":\"$(cat /proc/sys/kernel/random/uuid)\",\"type\":\"r1.warmup\",\"occurred_at\":\"$(date -u +%FT%T.%3NZ)\",\"schema_version\":1,\"payload\":{}}" || true
  done
}

prom() {   # prom <query> <eval epoch> -> one number (or empty)
  curl -fsS --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode "query=$1" --data-urlencode "time=$2" 2>/dev/null \
    | jq -r '.data.result[0].value[1] // empty' 2>/dev/null | awk '{ if ($1 == "NaN") print ""; else printf "%.4g", $1 }'
}

# server-side columns for summary.tsv, read from Prometheus over the run's window
EXTRAS=()
collect_after_run() {   # collect_after_run <variant> <t0> <t1> <lap json>
  local v=$1 t0=$2 t1=$3 j=$4 w ok bursts reqs inst
  w="$(( t1 - t0 ))s"; inst="instance=~\".*:$PORT\""
  sleep 3   # one more scrape after k6 ended
  ok=$(jq -r '.metrics.resp_202.count // 0' "$j"); reqs=$(jq -r '.metrics.http_reqs.count // 0' "$j")
  bursts=$(( $(secs "$HTTP_DURATION") / 2 ))
  EXTRAS=(
    --extra "admitted_per_burst=$(awk -v a="$ok" -v n="$TENANTS" -v b="$bursts" 'BEGIN { printf "%.1f", a / n / b }')"
    --extra "check_p50_ms=$(prom "1000 * histogram_quantile(0.5, sum by (le) (increase(ep_ingest_limit_check_duration_seconds_bucket{$inst}[$w])))" "$t1")"
    --extra "check_p99_ms=$(prom "1000 * histogram_quantile(0.99, sum by (le) (increase(ep_ingest_limit_check_duration_seconds_bucket{$inst}[$w])))" "$t1")"
    --extra "script_p99_ms=$(prom "1000 * histogram_quantile(0.99, sum by (le) (increase(ep_ratelimit_script_duration_seconds_bucket{$inst}[$w])))" "$t1")"
    --extra "redis_cmds_per_req=$(prom "sum(increase(redis_commands_total{job=\"redis\",instance=\"redis-exporter:9121\"}[$w])) / $reqs" "$t1")"
    --extra "redis_cpu_ms_per_1k=$(prom "1e6 * sum(increase(redis_cpu_sys_seconds_total{job=\"redis\",instance=\"redis-exporter:9121\"}[$w]) + increase(redis_cpu_user_seconds_total{job=\"redis\",instance=\"redis-exporter:9121\"}[$w])) / $reqs" "$t1")"
    --extra "api_cpu_pct=$(prom "100 * rate(process_cpu_seconds_total{$inst}[$w])" "$t1")"
  )
}

run_k6() {   # run_k6 <variant> <testid>
  ( cd "$K6_DIR" && env RESULTS_NAME="$RESULTS_NAME" RESULTS_ROOT="$HERE/results" LABEL="$2" REPS=1 \
      SCRIPT="stage-5/R1/script.js" ROUTE="$ROUTE" BASE_URL="$BASE_URL" \
      RATE="$(( TENANTS * LIMIT * FACTOR * 2 ))" DURATION="$HTTP_DURATION" OFFSET_MS="$OFFSET_MS" \
      ALGORITHM="$1" R1_KEYS="$R1_KEYS" PHASE=measured ./runner.sh )
}

part_http() {
  seed_tenants
  . "$KEYS_FILE"
  local rep v testid t0 t1 st j
  for rep in $(seq 1 "$REPEATS"); do
    for v in $(rotate $((rep - 1)) $HTTP_VARIANTS); do
      testid="r1-http-${v}-n${rep}"
      log "http rep $rep variant $v ($testid)"
      start_server "$v"
      warm_up; sleep "$GAP"
      t0=$(date +%s); st=ok
      run_k6 "$v" "$testid" || { st=FAILED; log "!! $testid failed: check its manifest.md (dropped iterations?)"; }
      t1=$(date +%s)
      record "$testid" http "$t0" "$t1" "$st"
      j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
      if [ -n "$j" ]; then
        collect_after_run "$v" "$t0" "$t1" "$j"
        # 429 is the expected refusal here, not a failure: --err-limit-pct 100 keeps the verdict about latency
        python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase http --rate "$(( TENANTS * LIMIT * FACTOR ))" \
          --var "algorithm=$v" --ok-code 202 --fail-code 429 --err-limit-pct 100 "${EXTRAS[@]}" --out "$SUMMARY_TSV" \
          || log "WARN: analyze.py failed for $testid"
      else
        log "WARN: no k6 summary for $testid"
      fi
      stop_server
    done
  done
}

# ---- 7. Main ----------------------------------------------------------------------
plan
preflight
mkdir -p "$OUT"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
env_snapshot
has_part bench && part_bench
has_part http && part_http

if [ -s "$BENCH_TSV" ]; then
  log "bench ($BENCH_TSV), selected columns:"
  cut -f1,2,7,9,10,11,13,15,16,17,19 "$BENCH_TSV" | column -t
fi
[ -s "$SUMMARY_TSV" ] && { log "http ($SUMMARY_TSV):"; python3 "$ANALYZE" table "$SUMMARY_TSV"; }
log "done. Zoom Grafana to the windows in $RUNS_TSV (epoch seconds)."
