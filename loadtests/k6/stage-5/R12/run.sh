#!/usr/bin/env bash
# R12 Clock skew: two ingest nodes share one tenant's limit in Redis; node B's clock is off by SKEW ms. With the
# production limiter (LIMITER_CLOCK=redis: the Lua script reads Redis TIME) the skew cannot matter; with
# LIMITER_CLOCK=app (experiment-only: each node sends its own time, + LIMITER_CLOCK_SKEW_MS on B) it does. Measured:
# requests admitted per node and in total, for the token bucket, fixed window and sliding log.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh
#         REPEATS=1 ALGS=token VARIANTS="redis-0 app-1000" RESULTS_NAME=r12-trial ./run.sh     plumbing trial
#         ./run.sh                                          the full experiment (about 35 min)
set -euo pipefail

# ---- 1. Settings ----------------------------------------------------------------
EXP_ID="R12"
RESULTS_NAME="${RESULTS_NAME:-r12-$(date +%Y%m%d-%H%M)}"
ALGS="${ALGS:-token fixed sliding-log}"                         # LIMITER_ALGORITHM of both nodes
VARIANTS="${VARIANTS:-redis-0 redis-1000 app-0 app-200 app-1000}"   # <clock>-<skew ms of node B>
REPEATS="${REPEATS:-3}"
DURATION="${DURATION:-30s}"
RATE="${RATE:-1000}"                  # offered, both nodes together (500/s each, strictly alternating)
LIMIT="${LIMIT:-200}"                 # tenant rate_per_s (window algorithms: 200 per 1 s window)
BURST="${BURST:-200}"
GAP="${GAP:-3}"                       # after the nodes are ready, before k6 (the limiter keys are deleted first)
PORTS="${PORTS:-8001 8002}"           # A, B (B is skewed); both scraped by the Prometheus job eventpulse-nodejs
CPUS="${CPUS:-0,6 4,10}"              # one pair per port; k6 keeps 1,2,3,7,8,9
ADMIN_URL="${ADMIN_URL:-http://localhost:8020}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
DRY_RUN="${DRY_RUN:-0}"

ROUTE="/healthz"
TENANT=r12_t

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
RUNNER="$K6_DIR/runner.sh"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY_TSV="$OUT/summary.tsv"
KEYS_FILE="$REPO/.run/r12-tenants.env"
SERVER_CMD='taskset -c "$SERVER_CPUS" node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js'

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[r12 %(%H:%M:%S)T] %s\n' -1 "$*"; }
secs() { case "$1" in *m) echo $(( ${1%m} * 60 ));; *s) echo "${1%s}";; *) echo "$1";; esac; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
ports=($PORTS); cpus=($CPUS)
[ ${#ports[@]} -eq 2 ] && [ ${#cpus[@]} -eq 2 ] || die "PORTS and CPUS need exactly two entries each"
URLS="http://localhost:${ports[0]},http://localhost:${ports[1]}"
for v in $VARIANTS; do [[ "$v" =~ ^(redis|app)-[0-9]+$ ]] || die "variant '$v' is not <redis|app>-<skew ms>"; done

# ---- 3. Plan -------------------------------------------------------------------
D=$(secs "$DURATION")
n_runs=$(( $(wc -w <<<"$ALGS") * $(wc -w <<<"$VARIANTS") * REPEATS ))
log "R12 plan: tenant $TENANT limit $LIMIT/s burst $BURST; $RATE req/s alternating :${ports[0]} (A) / :${ports[1]} (B, skewed), $DURATION per run"
log "  algorithms [$ALGS] x variants [$VARIANTS] x $REPEATS repeats = $n_runs runs; about $(( n_runs * (D + GAP + 12) / 60 )) min; results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  for rep in $(seq 1 "$REPEATS"); do for a in $ALGS; do log "  rep $rep $a: $(rotate $((rep - 1)) $VARIANTS)"; done; done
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
  grep -q LIMITER_CLOCK "$REPO/services/ingest-api/dist/config.js" || die "ingest-api dist predates LIMITER_CLOCK: pnpm --filter ingest-api build"
  local p; for p in "${ports[@]}"; do [ -z "$(ss -Htln "( sport = :$p )")" ] || die "something already listens on :$p (make api-multi-stop?)"; done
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
    echo "host clock: $(timedatectl show -p NTPSynchronized --value 2>/dev/null || echo '?') NTP-synchronized; redis TIME - host: $(( $(rcli TIME | head -1 | tr -d '\r') - $(date +%s) )) s"
    echo "redis: $(rcli INFO server | grep -m1 redis_version | tr -d '\r')"
    echo "nodes: A :${ports[0]} on ${cpus[0]}, B :${ports[1]} on ${cpus[1]}; LIMITER_MODE=direct, LIMITER_FAILURE_POLICY=local, LIMITER_EXPECTED_NODES=2; B gets LIMITER_CLOCK_SKEW_MS=<skew>"
    echo "settings: ALGS=[$ALGS] VARIANTS=[$VARIANTS] REPEATS=$REPEATS DURATION=$DURATION RATE=$RATE LIMIT=$LIMIT BURST=$BURST GAP=$GAP"
  } > "$OUT/env.txt"
}

seed_tenant() (
  set -a; . "$REPO/infra/compose/.env"; . "$REPO/services/admin-api/.env"; set +a
  : "${ADMIN_API_KEY:?ADMIN_API_KEY (services/admin-api/.env)}"
  docker exec ep-postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -qc "INSERT INTO tenants (tenant_id, name) VALUES ('$TENANT','$TENANT') ON CONFLICT DO NOTHING"
  admin() { curl -fsS -X "$1" "$ADMIN_URL$2" -H "Authorization: Bearer $ADMIN_API_KEY" -H 'content-type: application/json' ${3:+-d "$3"}; }
  admin PUT "/v1/admin/tenants/$TENANT/limits" "{\"rate_per_s\":$LIMIT,\"burst\":$BURST,\"max_payload_bytes\":4096,\"max_inflight\":10000,\"action_rate_per_min\":60,\"action_concurrency\":4,\"max_rules\":100}" >/dev/null
  mkdir -p "$(dirname "$KEYS_FILE")"
  echo "R12_KEY=$(admin POST "/v1/admin/tenants/$TENANT/api-keys" '{"label":"r12"}' | jq -r .api_key)" >"$KEYS_FILE"
)

# the tenant's limiter keys (rl:tb / rl:fw / rl:sl ... :{r12_t}...): deleted before every run, so each run starts
# from a full bucket / empty windows and no timestamp from a skewed node of the previous run is left behind
clear_keys() { rcli --scan --pattern "rl:*{$TENANT}*" | xargs -r -n 500 docker exec -i ep-redis redis-cli DEL >/dev/null 2>&1 || true; }

listener_pid() { ss -Htlnp "( sport = :$1 )" 2>/dev/null | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2 || true; }
start_node() {   # start_node <i> <alg> <clock> <skew>
  local port=${ports[$1]} cpu=${cpus[$1]}
  env AUTH_SOURCE=postgres REDIS_MODE=standalone RATE_LIMIT_ENABLED=true LIMITER_MODE=direct LIMITER_ALGORITHM="$2" \
    LIMITER_CLOCK="$3" LIMITER_CLOCK_SKEW_MS="$4" LIMITER_FAILURE_POLICY=local LIMITER_EXPECTED_NODES=2 PORT="$port" SERVER_CPUS="$cpu" \
    bash -c "cd \"$REPO\" && exec $SERVER_CMD" >>"$OUT/server-$port.out" 2>&1 &
}
stop_nodes() {
  local p pid
  for p in "${ports[@]}"; do pid=$(listener_pid "$p"); [ -n "$pid" ] && kill -TERM "$pid" 2>/dev/null; done
  for _ in $(seq 1 20); do [ -z "$(listener_pid "${ports[0]}")$(listener_pid "${ports[1]}")" ] && break; sleep 0.5; done
  for p in "${ports[@]}"; do pid=$(listener_pid "$p"); [ -n "$pid" ] && kill -KILL "$pid" 2>/dev/null; done
  return 0
}
start_nodes() {   # start_nodes <alg> <clock> <skew of B>
  stop_nodes
  start_node 0 "$1" "$2" 0; start_node 1 "$1" "$2" "$3"
  local p; for p in "${ports[@]}"; do
    for _ in $(seq 1 40); do curl -fsS --max-time 1 "http://localhost:$p/readyz" >/dev/null 2>&1 && break; sleep 0.5; done
    curl -fsS --max-time 2 "http://localhost:$p/readyz" >/dev/null || die "ingest-api :$p not ready (see $OUT/server-$p.out)"
  done
}
trap stop_nodes EXIT

run_k6() {   # run_k6 <alg> <variant> <testid>
  ( cd "$K6_DIR" && env RESULTS_NAME="$RESULTS_NAME" RESULTS_ROOT="$HERE/results" LABEL="$3" REPS=1 \
      SCRIPT="stage-5/R12/script.js" ROUTE="$ROUTE" BASE_URL="http://localhost:${ports[0]}" URLS="$URLS" \
      RATE="$RATE" DURATION="$DURATION" VARIANT="$2" ALG="$1" R12_KEY="$R12_KEY" ./runner.sh )
}

# ---- 5. One run ---------------------------------------------------------------------
EXTRAS=()
collect_after_run() {   # collect_after_run <alg> <t0> <t1> <json>
  local alg=$1 t0=$2 t1=$3 j=$4 w inst a b sa sb ideal
  w="$(( t1 - t0 ))s"; inst="job=\"eventpulse-nodejs\",instance=~\".*:(${ports[0]}|${ports[1]})\""
  a=$(jq -r '.metrics.r12_ok_a.count // 0' "$j"); b=$(jq -r '.metrics.r12_ok_b.count // 0' "$j")
  sa=$(jq -r '.metrics.r12_sent_a.count // 0' "$j"); sb=$(jq -r '.metrics.r12_sent_b.count // 0' "$j")
  # the exact limiter's answer for the k6 duration: token = a full bucket + LIMIT/s; windows = LIMIT per window
  if [ "$alg" = token ]; then ideal=$(( BURST + LIMIT * D )); else ideal=$(( LIMIT * D )); fi
  EXTRAS=(
    --extra "ok_a=$a" --extra "ok_b=$b" --extra "sent_a=$sa" --extra "sent_b=$sb"
    --extra "ok_a_s=$(awk -v x="$a" -v d="$D" 'BEGIN { printf "%.1f", x / d }')"
    --extra "ok_b_s=$(awk -v x="$b" -v d="$D" 'BEGIN { printf "%.1f", x / d }')"
    --extra "share_b=$(awk -v a="$a" -v b="$b" 'BEGIN { if (a + b == 0) print ""; else printf "%.3f", b / (a + b) }')"
    --extra "admitted=$(( a + b ))" --extra "ideal=$ideal"
    --extra "acc_err_pct=$(awk -v a="$(( a + b ))" -v i="$ideal" 'BEGIN { printf "%.2f", 100 * (a - i) / i }')"
    --extra "fallbacks=$(prom "sum(increase(ep_ratelimit_fallback_total{$inst}[$w]))" "$t1")"
    --extra "clock_b=$(prom "max(ep_ratelimit_clock_skew_ms{job=\"eventpulse-nodejs\",instance=~\".*:${ports[1]}\"})" "$t1")"
  )
}

one_run() {   # one_run <alg> <variant> <rep>
  local alg=$1 v=$2 rep=$3 clock skew testid t0 t1 st=ok j
  clock=${v%%-*}; skew=${v#*-}
  testid="r12-${alg}-${v}-n${rep}"
  log "  $testid (LIMITER_CLOCK=$clock, B skew ${skew} ms)"
  start_nodes "$alg" "$clock" "$skew"
  clear_keys
  sleep "$GAP"
  t0=$(date +%s)
  run_k6 "$alg" "$v" "$testid" || st=FAILED   # k6 exits non-zero on 429 thresholds: expected
  t1=$(date +%s)
  record "$testid" measured "$t0" "$t1" "$st"
  sleep 3   # one more scrape before the window is read
  j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
  if [ -n "$j" ]; then
    collect_after_run "$alg" "$t0" "$t1" "$j"
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$RATE" \
      --var "alg=$alg" --var "variant=$v" --var "clock=$clock" --var "skew_ms=$skew" \
      --ok-code 202 --fail-code 429 --err-limit-pct 100 "${EXTRAS[@]}" --out "$SUMMARY_TSV" \
      || log "WARN: analyze.py failed for $testid"
  fi
  stop_nodes
}

# ---- 6. Main -------------------------------------------------------------------------
preflight
mkdir -p "$OUT"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
env_snapshot
seed_tenant; . "$KEYS_FILE"
for rep in $(seq 1 "$REPEATS"); do
  for alg in $ALGS; do
    for v in $(rotate $((rep - 1)) $VARIANTS); do one_run "$alg" "$v" "$rep"; done
  done
done
clear_keys

[ -s "$SUMMARY_TSV" ] && python3 "$ANALYZE" table "$SUMMARY_TSV"
log "done. Zoom Grafana to the windows in $RUNS_TSV."
