#!/usr/bin/env bash
# R14 Client behavior after 429: a client population sends a demand spike (BASE -> SPIKE -> BASE events/s) to ONE
# tenant limited to LIMIT/s, next to a quiet neighbor tenant on the same ingest node. The variable is how the client
# handles a 429 (CLIENTS): retry at once without a cap, retry at once with a cap, honor Retry-After, honor it with
# jitter. Measured: offered load (requests vs events), 429s, events delivered / given up, time until the 429s stop
# after the spike, and the neighbor's latency.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh
#         REPEATS=1 CLIENTS="immediate honor-jitter" RESULTS_NAME=r14-trial ./run.sh     plumbing trial
#         ./run.sh                                          the full experiment (about 22 min)
set -euo pipefail

# ---- 1. Settings ----------------------------------------------------------------
EXP_ID="R14"
RESULTS_NAME="${RESULTS_NAME:-r14-$(date +%Y%m%d-%H%M)}"
CLIENTS="${CLIENTS:-immediate immediate-cap honor honor-jitter}"
REPEATS="${REPEATS:-3}"
BASE_RATE="${BASE_RATE:-150}"         # events/s before and after the spike (under the limit)
SPIKE_RATE="${SPIKE_RATE:-600}"       # events/s during the spike (3x the limit)
WARM_S="${WARM_S:-10}"
SPIKE_S="${SPIKE_S:-30}"
RECOVER_S="${RECOVER_S:-50}"
MAX_RETRIES="${MAX_RETRIES:-3}"       # immediate-cap, honor, honor-jitter
DEADLINE_S="${DEADLINE_S:-30}"        # immediate: retries until the event is this old
MAX_VUS="${MAX_VUS:-4000}"
NEIGHBOR_RATE="${NEIGHBOR_RATE:-50}"  # the neighbor tenant, no retries (its limit is 1000/s)
LIMIT="${LIMIT:-200}"                 # limited tenant: rate_per_s and burst (token bucket)
BURST="${BURST:-200}"
GAP="${GAP:-3}"                       # after the node is ready, before k6
PORT="${PORT:-8001}"                  # scraped by the Prometheus job eventpulse-nodejs
SERVER_CPUS="${SERVER_CPUS:-0,6}"     # k6 keeps 1,2,3,7,8,9
ADMIN_URL="${ADMIN_URL:-http://localhost:8020}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
DRY_RUN="${DRY_RUN:-0}"

ROUTE="/healthz"
TENANT=r14_t
NEIGHBOR=r14_n

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
RUNNER="$K6_DIR/runner.sh"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY_TSV="$OUT/summary.tsv"
KEYS_FILE="$REPO/.run/r14-tenants.env"
SERVER_CMD='taskset -c "$SERVER_CPUS" node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js'

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[r14 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for c in $CLIENTS; do [[ "$c" =~ ^(immediate|immediate-cap|honor|honor-jitter)$ ]] || die "unknown client '$c'"; done
D=$(( WARM_S + SPIKE_S + RECOVER_S ))

# ---- 3. Plan -------------------------------------------------------------------
n_runs=$(( $(wc -w <<<"$CLIENTS") * REPEATS ))
log "R14 plan: tenant $TENANT limit $LIMIT/s burst $BURST on :$PORT; demand $BASE_RATE -> $SPIKE_RATE (${SPIKE_S}s) -> $BASE_RATE events/s, ${D}s per run"
log "  neighbor $NEIGHBOR at $NEIGHBOR_RATE/s; retries: cap $MAX_RETRIES (immediate: until ${DEADLINE_S}s old)"
log "  clients [$CLIENTS] x $REPEATS repeats = $n_runs runs; about $(( n_runs * (D + GAP + 15) / 60 )) min; results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  for rep in $(seq 1 "$REPEATS"); do log "  rep $rep: $(rotate $((rep - 1)) $CLIENTS)"; done
  log "DRY_RUN=1: nothing was started or measured"
  exit 0
fi

# ---- 4. Helpers -------------------------------------------------------------------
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
  [ -z "$(ss -Htln "( sport = :$PORT )")" ] || die "something already listens on :$PORT (make api-multi-stop?)"
  [ "$("$REPO/scripts/redis.sh" primary 2>/dev/null)" = ep-redis ] || die "ep-redis is not the ep-main primary: make redis-failback"
  curl -fsS --max-time 3 "$ADMIN_URL/healthz" >/dev/null || die "admin-api not reachable at $ADMIN_URL (make up)"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null || log "WARN: Prometheus not ready: the Prometheus columns stay empty"
  return 0
}

env_snapshot() {
  {
    echo "experiment: $EXP_ID   date: $(date -Is)"
    echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
    echo "kernel: $(uname -r)   cpus: $(nproc)   node: $(node -v)   k6: $(k6 version 2>/dev/null | head -1)"
    echo "redis: $(rcli INFO server | grep -m1 redis_version | tr -d '\r')"
    echo "node: :$PORT on $SERVER_CPUS; LIMITER_MODE=direct LIMITER_ALGORITHM=token LIMITER_FAILURE_POLICY=local; k6 on 1,2,3,7,8,9"
    echo "tenants: $TENANT rate_per_s=$LIMIT burst=$BURST; $NEIGHBOR rate_per_s=1000 burst=1000"
    echo "settings: CLIENTS=[$CLIENTS] REPEATS=$REPEATS BASE_RATE=$BASE_RATE SPIKE_RATE=$SPIKE_RATE WARM_S=$WARM_S SPIKE_S=$SPIKE_S RECOVER_S=$RECOVER_S"
    echo "          MAX_RETRIES=$MAX_RETRIES DEADLINE_S=$DEADLINE_S MAX_VUS=$MAX_VUS NEIGHBOR_RATE=$NEIGHBOR_RATE GAP=$GAP"
  } > "$OUT/env.txt"
}

seed_tenants() (
  set -a; . "$REPO/infra/compose/.env"; . "$REPO/services/admin-api/.env"; set +a
  : "${ADMIN_API_KEY:?ADMIN_API_KEY (services/admin-api/.env)}"
  admin() { curl -fsS -X "$1" "$ADMIN_URL$2" -H "Authorization: Bearer $ADMIN_API_KEY" -H 'content-type: application/json' ${3:+-d "$3"}; }
  lim() { printf '{"rate_per_s":%s,"burst":%s,"max_payload_bytes":4096,"max_inflight":10000,"action_rate_per_min":60,"action_concurrency":4,"max_rules":100}' "$1" "$2"; }
  for t in "$TENANT" "$NEIGHBOR"; do
    docker exec ep-postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -qc "INSERT INTO tenants (tenant_id, name) VALUES ('$t','$t') ON CONFLICT DO NOTHING"
  done
  admin PUT "/v1/admin/tenants/$TENANT/limits" "$(lim "$LIMIT" "$BURST")" >/dev/null
  admin PUT "/v1/admin/tenants/$NEIGHBOR/limits" "$(lim 1000 1000)" >/dev/null
  mkdir -p "$(dirname "$KEYS_FILE")"
  {
    echo "R14_KEY=$(admin POST "/v1/admin/tenants/$TENANT/api-keys" '{"label":"r14"}' | jq -r .api_key)"
    echo "R14_NKEY=$(admin POST "/v1/admin/tenants/$NEIGHBOR/api-keys" '{"label":"r14"}' | jq -r .api_key)"
  } >"$KEYS_FILE"
)

# both tenants' limiter keys: deleted before every run, so each run starts from a full bucket
clear_keys() { rcli --scan --pattern "rl:*{r14_*}*" | xargs -r -n 500 docker exec -i ep-redis redis-cli DEL >/dev/null 2>&1 || true; }

listener_pid() { ss -Htlnp "( sport = :$1 )" 2>/dev/null | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2 || true; }
stop_node() {
  local pid; pid=$(listener_pid "$PORT"); [ -n "$pid" ] && kill -TERM "$pid" 2>/dev/null
  for _ in $(seq 1 20); do [ -z "$(listener_pid "$PORT")" ] && break; sleep 0.5; done
  pid=$(listener_pid "$PORT"); [ -n "$pid" ] && kill -KILL "$pid" 2>/dev/null
  return 0
}
start_node() {
  stop_node
  env AUTH_SOURCE=postgres REDIS_MODE=standalone RATE_LIMIT_ENABLED=true LIMITER_MODE=direct LIMITER_ALGORITHM=token \
    LIMITER_FAILURE_POLICY=local PORT="$PORT" SERVER_CPUS="$SERVER_CPUS" \
    bash -c "cd \"$REPO\" && exec $SERVER_CMD" >>"$OUT/server-$PORT.out" 2>&1 &
  for _ in $(seq 1 40); do curl -fsS --max-time 1 "http://localhost:$PORT/readyz" >/dev/null 2>&1 && break; sleep 0.5; done
  curl -fsS --max-time 2 "http://localhost:$PORT/readyz" >/dev/null || die "ingest-api :$PORT not ready (see $OUT/server-$PORT.out)"
}
trap stop_node EXIT

run_k6() {   # run_k6 <client> <testid>
  ( cd "$K6_DIR" && env RESULTS_NAME="$RESULTS_NAME" RESULTS_ROOT="$HERE/results" LABEL="$2" REPS=1 \
      SCRIPT="stage-5/R14/script.js" ROUTE="$ROUTE" BASE_URL="http://localhost:$PORT" URL="http://localhost:$PORT" \
      CLIENT="$1" BASE_RATE="$BASE_RATE" SPIKE_RATE="$SPIKE_RATE" WARM_S="$WARM_S" SPIKE_S="$SPIKE_S" RECOVER_S="$RECOVER_S" \
      MAX_RETRIES="$MAX_RETRIES" DEADLINE_S="$DEADLINE_S" MAX_VUS="$MAX_VUS" NEIGHBOR_RATE="$NEIGHBOR_RATE" \
      R14_KEY="$R14_KEY" R14_NKEY="$R14_NKEY" ./runner.sh )
}

# ---- 5. One run ---------------------------------------------------------------------
EXTRAS=()
collect_after_run() {   # collect_after_run <t0> <t1> <json>
  local t0=$1 t1=$2 j=$3 w inst ev req last
  w="$(( t1 - t0 ))s"; inst="job=\"eventpulse-nodejs\",instance=~\".*:$PORT\""
  m() { jq -r ".metrics.$1.$2 // 0" "$j"; }
  ev=$(m r14_events count); req=$(( $(m resp_202 count) + $(m resp_429 count) + $(m resp_other count) ))
  last=$(m r14_last_429_ms max)
  EXTRAS=(
    --extra "events=$ev" --extra "requests=$req"
    --extra "amplif=$(awk -v r="$req" -v e="$ev" 'BEGIN { if (e == 0) print ""; else printf "%.2f", r / e }')"
    --extra "delivered=$(m r14_delivered count)" --extra "gave_up=$(m r14_gave_up count)"
    --extra "spike_req_s=$(awk -v x="$(m r14_req_spike count)" -v d="$SPIKE_S" 'BEGIN { printf "%.0f", x / d }')"
    --extra "recover_req_s=$(awk -v x="$(m r14_req_recover count)" -v d="$RECOVER_S" 'BEGIN { printf "%.0f", x / d }')"
    --extra "recover_429=$(m r14_recover_429 count)"
    --extra "settle_s=$(awk -v l="$last" -v e="$(( (WARM_S + SPIKE_S) * 1000 ))" 'BEGIN { s = (l - e) / 1000; if (s < 0) s = 0; printf "%.1f", s }')"
    --extra "attempts_p99=$(m r14_attempts '"p(99)"')"
    --extra "deliver_p99_ms=$(m r14_event_ms '"p(99)"')"
    --extra "nb_p99_ms=$(m r14_neighbor_ms '"p(99)"')" --extra "nb_fail=$(m r14_neighbor_fail count)"
    --extra "node_cpu=$(prom "max_over_time(rate(process_cpu_seconds_total{$inst}[15s])[$w:5s])" "$t1")"
    --extra "redis_cpu=$(prom "max_over_time(sum(rate(redis_cpu_user_seconds_total{job=\"redis\",instance=\"redis-exporter:9121\"}[15s]))[$w:5s])" "$t1")"
  )
}

one_run() {   # one_run <client> <rep>
  local c=$1 rep=$2 testid t0 t1 st=ok j
  testid="r14-${c}-n${rep}"
  log "  $testid"
  start_node
  clear_keys
  sleep "$GAP"
  t0=$(date +%s)
  run_k6 "$c" "$testid" || st=FAILED   # k6 exits non-zero on 429 thresholds: expected
  t1=$(date +%s)
  record "$testid" measured "$t0" "$t1" "$st"
  sleep 3   # one more scrape before the window is read
  j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
  if [ -n "$j" ]; then
    collect_after_run "$t0" "$t1" "$j"
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$SPIKE_RATE" \
      --var "client=$c" --ok-code 202 --fail-code 429 --err-limit-pct 100 "${EXTRAS[@]}" --out "$SUMMARY_TSV" \
      || log "WARN: analyze.py failed for $testid"
  fi
  stop_node
}

# ---- 6. Main -------------------------------------------------------------------------
preflight
mkdir -p "$OUT"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
env_snapshot
seed_tenants; . "$KEYS_FILE"
for rep in $(seq 1 "$REPEATS"); do
  for c in $(rotate $((rep - 1)) $CLIENTS); do one_run "$c" "$rep"; done
done
clear_keys

[ -s "$SUMMARY_TSV" ] && python3 "$ANALYZE" table "$SUMMARY_TSV"
log "done. Zoom Grafana to the windows in $RUNS_TSV."
