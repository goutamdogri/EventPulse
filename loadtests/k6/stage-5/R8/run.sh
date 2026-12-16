#!/usr/bin/env bash
# R8 Cache penetration: flood one ingest node with API keys that do not exist and count what reaches Postgres, with
# and without negative caching, for random keys and for a small set of repeated bad keys.
# ONE command runs the whole experiment:  ./run.sh
#
# Every request is authenticated first (limits middleware: the API key decides the tenant, before any rate limit).
# With AUTH_SOURCE=postgres a key goes through the "key" cache: L1 (LRU, 10 000 entries) -> L2 (redis-cache) ->
# Postgres (SELECT ... FROM api_keys WHERE key_hash = $1). An unknown key is a negative answer, cached for
# AUTH_NEG_TTL_MS. A legitimate tenant sends alongside, to see what the flood costs it.
#
# Cells (pattern x variant):
#   pattern random   every bad key is new;  pattern repeat   50 bad keys over and over
#   variant neg      AUTH_NEG_TTL_MS=5000 (the default)
#   variant noneg    AUTH_NEG_TTL_MS=1 (a negative answer expires at once: "no negative caching")
#
# Usage:  DRY_RUN=1 ./run.sh
#         REPEATS=1 CELLS="random:neg repeat:neg" RESULTS_NAME=r8-trial ./run.sh     plumbing trial (never quoted)
#         ./run.sh                                          the full experiment (about 15 min)
set -euo pipefail

# ---- 1. Settings ----------------------------------------------------------------
EXP_ID="R8"
RESULTS_NAME="${RESULTS_NAME:-r8-$(date +%Y%m%d-%H%M)}"
CELLS="${CELLS:-random:neg random:noneg repeat:neg repeat:noneg}"
REPEATS="${REPEATS:-3}"
DURATION="${DURATION:-60s}"
BAD_RATE="${BAD_RATE:-1500}"
LEGIT_RATE="${LEGIT_RATE:-200}"
POOL="${POOL:-50}"
NEG_TTL_MS="${NEG_TTL_MS:-5000}"
PORT="${PORT:-8001}"
SERVER_CPUS="${SERVER_CPUS:-0,6}"
GAP="${GAP:-6}"                       # > NEG_TTL: the previous cell's negative entries are gone
ADMIN_URL="${ADMIN_URL:-http://localhost:8020}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
DRY_RUN="${DRY_RUN:-0}"

BASE_URL="http://localhost:$PORT"
ROUTE="/healthz"
TENANT=r8_t
L2_INST='redis://redis-cache:6390'

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
RUNNER="$K6_DIR/runner.sh"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY_TSV="$OUT/summary.tsv"
KEYS_FILE="$REPO/.run/r8-tenants.env"
SERVER_CMD='taskset -c "$SERVER_CPUS" node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js'

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[r8 %(%H:%M:%S)T] %s\n' -1 "$*"; }
secs() { case "$1" in *m) echo $(( ${1%m} * 60 ));; *s) echo "${1%s}";; *) echo "$1";; esac; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
D=$(secs "$DURATION")

# ---- 3. Plan -------------------------------------------------------------------
n_runs=$(( $(wc -w <<<"$CELLS") * REPEATS ))
log "R8 plan: cells [$CELLS] x $REPEATS repeats, $DURATION each: $BAD_RATE bad req/s + $LEGIT_RATE legit req/s on :$PORT ($SERVER_CPUS)"
log "  neg = AUTH_NEG_TTL_MS=$NEG_TTL_MS, noneg = 1; repeat pool $POOL keys; about $(( n_runs * (D + GAP + 15) / 60 )) min; results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  for rep in $(seq 1 "$REPEATS"); do log "  rep $rep: $(rotate $((rep - 1)) $CELLS)"; done
  log "DRY_RUN=1: nothing was started or measured"
  exit 0
fi

# ---- 4. Helpers ----------------------------------------------------------------------
prom() {
  curl -fsS --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode "query=$1" --data-urlencode "time=$2" 2>/dev/null \
    | jq -r '.data.result[0].value[1] // empty' 2>/dev/null | awk '{ if ($1 == "NaN") print ""; else printf "%.4g", $1 }'
}
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }
rc() { docker exec ep-redis-cache redis-cli -p 6390 "$@"; }

preflight() {
  for c in node jq curl python3 taskset ss k6 docker; do command -v "$c" >/dev/null || die "'$c' not found"; done
  [ -x "$RUNNER" ] || die "$RUNNER missing or not executable"
  [ -f "$REPO/services/ingest-api/dist/main.js" ] || die "ingest-api is not built: pnpm --filter ingest-api build"
  [ -z "$(ss -Htln "( sport = :$PORT )")" ] || die "something already listens on :$PORT"
  rc PING >/dev/null || die "ep-redis-cache not reachable (make up)"
  curl -fsS --max-time 3 "$ADMIN_URL/healthz" >/dev/null || die "admin-api not reachable at $ADMIN_URL (make up)"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null || log "WARN: Prometheus not ready: the Postgres/memory columns stay empty"
}

env_snapshot() {
  {
    echo "experiment: $EXP_ID   date: $(date -Is)"
    echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
    echo "kernel: $(uname -r)   cpus: $(nproc)   node: $(node -v)   k6: $(k6 version 2>/dev/null | head -1)"
    echo "ingest-api :$PORT on $SERVER_CPUS; AUTH_SOURCE=postgres, AUTH_CACHE_TTL_MS default 30000, CACHE_MODE default (full), CACHE_L1_MAX_ENTRIES default 10000, CACHE_PG_POOL_MAX default 4"
    echo "redis-cache: $(rc INFO server | grep -m1 redis_version | tr -d '\r')  maxmemory $(rc CONFIG GET maxmemory | tail -1 | tr -d '\r')  policy $(rc CONFIG GET maxmemory-policy | tail -1 | tr -d '\r')"
    echo "settings: CELLS=[$CELLS] REPEATS=$REPEATS DURATION=$DURATION BAD_RATE=$BAD_RATE LEGIT_RATE=$LEGIT_RATE POOL=$POOL NEG_TTL_MS=$NEG_TTL_MS GAP=$GAP"
  } > "$OUT/env.txt"
}

seed_tenant() (
  set -a; . "$REPO/infra/compose/.env"; . "$REPO/services/admin-api/.env"; set +a
  : "${ADMIN_API_KEY:?ADMIN_API_KEY (services/admin-api/.env)}"
  docker exec ep-postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -qc "INSERT INTO tenants (tenant_id, name) VALUES ('$TENANT','$TENANT') ON CONFLICT DO NOTHING"
  admin() { curl -fsS -X "$1" "$ADMIN_URL$2" -H "Authorization: Bearer $ADMIN_API_KEY" -H 'content-type: application/json' ${3:+-d "$3"}; }
  admin PUT "/v1/admin/tenants/$TENANT/limits" '{"rate_per_s":2000,"burst":2000,"max_payload_bytes":4096,"max_inflight":10000,"action_rate_per_min":60,"action_concurrency":4,"max_rules":100}' >/dev/null
  mkdir -p "$(dirname "$KEYS_FILE")"
  echo "R8_KEY=$(admin POST "/v1/admin/tenants/$TENANT/api-keys" '{"label":"r8"}' | jq -r .api_key)" >"$KEYS_FILE"
)

# ---- 5. Server -----------------------------------------------------------------------
SERVER_PID=""; LAUNCH_PID=""
listener_pid() { ss -Htlnp "( sport = :$PORT )" 2>/dev/null | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2 || true; }
start_server() {   # start_server <variant>
  stop_server
  local neg=$NEG_TTL_MS; [ "$1" = noneg ] && neg=1
  env AUTH_SOURCE=postgres AUTH_NEG_TTL_MS="$neg" PORT="$PORT" SERVER_CPUS="$SERVER_CPUS" \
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
  p=$(listener_pid); [ -n "$p" ] && kill -KILL "$p" 2>/dev/null || true
  SERVER_PID=""; LAUNCH_PID=""
  return 0
}
# every cell starts equal: no key:* entries in L2 (fresh node = empty L1)
clear_l2() { rc --scan --pattern 'key:*' | xargs -r -n 500 docker exec -i ep-redis-cache redis-cli -p 6390 DEL >/dev/null 2>&1 || true; }
trap stop_server EXIT

# ---- 6. One run -----------------------------------------------------------------------
run_k6() {   # run_k6 <pattern> <variant> <testid>
  ( cd "$K6_DIR" && env RESULTS_NAME="$RESULTS_NAME" RESULTS_ROOT="$HERE/results" LABEL="$3" REPS=1 \
      SCRIPT="stage-5/R8/script.js" ROUTE="$ROUTE" BASE_URL="$BASE_URL" PATTERN="$1" VARIANT="$2" POOL="$POOL" \
      BAD_RATE="$BAD_RATE" LEGIT_RATE="$LEGIT_RATE" DURATION="$DURATION" R8_KEY="$R8_KEY" ./runner.sh )
}

EXTRAS=()
collect_after_run() {   # collect_after_run <t0> <t1> <json>
  local t0=$1 t1=$2 j=$3 w inst k loads pgx
  w="$(( t1 - t0 ))s"; inst="job=\"eventpulse-nodejs\",instance=~\".*:$PORT\""; k="cache=\"key\",$inst"
  loads=$(prom "sum(increase(ep_cache_origin_loads_total{$k}[$w]))" "$t1")
  pgx=$(prom "sum(increase(pg_stat_database_xact_commit{job=\"postgres\",datname=\"eventpulse\"}[$w]))" "$t1")
  per_s() { awk -v c="${1:-}" -v d="$D" 'BEGIN { if (c == "") print ""; else printf "%.0f", c / d }'; }
  EXTRAS=(
    --extra "auth_loads_s=$(per_s "$loads")"
    --extra "pg_xact_s=$(per_s "$pgx")"
    --extra "neg_hits=$(prom "sum(increase(ep_cache_requests_total{$k,result=\"negative\"}[$w]))" "$t1")"
    --extra "coalesced=$(prom "sum(increase(ep_cache_coalesced_total{$k}[$w]))" "$t1")"
    --extra "l1_entries_max=$(prom "max_over_time(ep_cache_l1_entries{$k}[$w])" "$t1")"
    --extra "l2_keys_max=$(prom "max_over_time(redis_db_keys{instance=\"$L2_INST\",db=\"db0\"}[$w])" "$t1")"
    --extra "l2_mem_max_mb=$(prom "max_over_time(redis_memory_used_bytes{instance=\"$L2_INST\"}[$w]) / 1e6" "$t1")"
    --extra "l2_ops_s=$(prom "rate(redis_commands_processed_total{instance=\"$L2_INST\"}[$w])" "$t1")"
    --extra "node_cpu=$(prom "rate(process_cpu_seconds_total{$inst}[$w])" "$t1")"
    --extra "legit_p99_ms=$(jq -r '.metrics["http_req_duration{scenario:legit}"]["p(99)"] // empty' "$j" | awk '{ printf "%.2f", $1 }')"
    --extra "bad_p99_ms=$(jq -r '.metrics["http_req_duration{scenario:bad}"]["p(99)"] // empty' "$j" | awk '{ printf "%.2f", $1 }')"
    --extra "legit_not202=$(jq -r '.metrics.r8_legit_not202.count // 0' "$j")"
  )
}

one_run() {   # one_run <pattern> <variant> <rep>
  local pat=$1 v=$2 rep=$3 testid t0 t1 st=ok j
  testid="r8-${pat}-${v}-n${rep}"
  log "  $testid"
  clear_l2
  start_server "$v"
  t0=$(date +%s)
  run_k6 "$pat" "$v" "$testid" || st=FAILED
  t1=$(date +%s)
  record "$testid" measured "$t0" "$t1" "$st"
  sleep 3
  j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
  if [ -n "$j" ]; then
    collect_after_run "$t0" "$t1" "$j"
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$(( BAD_RATE + LEGIT_RATE ))" \
      --var "pattern=$pat" --var "variant=$v" --ok-code 401 --fail-code 503 --err-limit-pct 100 "${EXTRAS[@]}" --out "$SUMMARY_TSV" \
      || log "WARN: analyze.py failed for $testid"
  fi
  stop_server
  sleep "$GAP"
}

# ---- 7. Main -------------------------------------------------------------------------
preflight
mkdir -p "$OUT"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
env_snapshot
seed_tenant; . "$KEYS_FILE"
for rep in $(seq 1 "$REPEATS"); do
  for c in $(rotate $((rep - 1)) $CELLS); do one_run "${c%%:*}" "${c##*:}" "$rep"; done
done

[ -s "$SUMMARY_TSV" ] && python3 "$ANALYZE" table "$SUMMARY_TSV"
log "done. Zoom Grafana to the windows in $RUNS_TSV."
