#!/usr/bin/env bash
# R7 Stale configuration and lost invalidation: lower a tenant's limit under load and measure how long each node keeps
# enforcing the OLD limit, when config.changed arrives on time, late, or never.
# ONE command runs the whole experiment:  ./run.sh
#
# Two ingest nodes (:8001, :8002) serve tenant r7_t (limit 1000/s, burst 1000) at 500 req/s: nothing is refused. At
# CHANGE_AT s into the run, k6 itself PUTs the new limits (100/s, burst 100) through admin-api: the "incident" fix.
#   admin write --tx--> outbox --outbox-relay (:8021)--> config.changed --> each node's invalidator --> cfg cache
# k6 tells old from new per response (RateLimit-Remaining > 100 = old limits) and records the last old response per
# node: staleness = that minus the PUT's commit.
#
# Variants:
#   on          the normal path (invalidation on, CFG_TTL_MS default 300 s)
#   delayed     the outbox relay is frozen (SIGSTOP) from before the change until DELAY s after it, then resumed
#               (SIGCONT): the message is late, not lost
#   lost-ttl30  CFG_INVALIDATION=off and CFG_TTL_MS=30000: only the TTL ends the staleness
#   lost-ttl10  the same with CFG_TTL_MS=10000 ("a shorter TTL for limits")
#
# Usage:  DRY_RUN=1 ./run.sh
#         REPEATS=1 VARIANTS="on lost-ttl10" RESULTS_NAME=r7-trial ./run.sh     plumbing trial (never quoted)
#         ./run.sh                                          the full experiment (about 16 min)
set -euo pipefail

# ---- 1. Settings ----------------------------------------------------------------
EXP_ID="R7"
RESULTS_NAME="${RESULTS_NAME:-r7-$(date +%Y%m%d-%H%M)}"
VARIANTS="${VARIANTS:-on delayed lost-ttl30 lost-ttl10}"
REPEATS="${REPEATS:-3}"
DURATION="${DURATION:-60s}"
RATE="${RATE:-500}"
CHANGE_AT="${CHANGE_AT:-15}"          # s into the k6 run
DELAY="${DELAY:-20}"                  # delayed: s the relay stays frozen after the change
OLD_RATE="${OLD_RATE:-1000}"; OLD_BURST="${OLD_BURST:-1000}"
NEW_RATE="${NEW_RATE:-100}";  NEW_BURST="${NEW_BURST:-100}"
K6_START_S="${K6_START_S:-1}"         # delayed: about how long runner.sh + k6 take before the scenario starts
PORTS="${PORTS:-8001 8002}"
CPUS="${CPUS:-0,6 4,10}"
RELAY_PORT="${RELAY_PORT:-8021}"
GAP="${GAP:-5}"
ADMIN_URL="${ADMIN_URL:-http://localhost:8020}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
DRY_RUN="${DRY_RUN:-0}"

ROUTE="/healthz"
TENANT=r7_t

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
RUNNER="$K6_DIR/runner.sh"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY_TSV="$OUT/summary.tsv"
KEYS_FILE="$REPO/.run/r7-tenants.env"
SERVER_CMD='taskset -c "$SERVER_CPUS" node --env-file=services/ingest-api/.env services/ingest-api/dist/main.js'

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[r7 %(%H:%M:%S)T] %s\n' -1 "$*"; }
secs() { case "$1" in *m) echo $(( ${1%m} * 60 ));; *s) echo "${1%s}";; *) echo "$1";; esac; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
ports=($PORTS); cpus=($CPUS)
[ ${#ports[@]} -eq 2 ] && [ ${#cpus[@]} -eq 2 ] || die "PORTS and CPUS need exactly two entries each"
URLS="http://localhost:${ports[0]},http://localhost:${ports[1]}"
D=$(secs "$DURATION")
[ $(( CHANGE_AT + 36 )) -lt "$D" ] || log "WARN: DURATION $DURATION may end before lost-ttl30's worst case (CHANGE_AT + 36 s)"

# ---- 3. Plan -------------------------------------------------------------------
n_runs=$(( $(wc -w <<<"$VARIANTS") * REPEATS ))
log "R7 plan: variants [$VARIANTS] x $REPEATS repeats, $DURATION at $RATE req/s over :${ports[0]} + :${ports[1]}"
log "  limit $OLD_RATE/s burst $OLD_BURST -> $NEW_RATE/s burst $NEW_BURST at ${CHANGE_AT}s; delayed: relay frozen until change + ${DELAY}s; about $(( n_runs * (D + GAP + 25) / 60 )) min; results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  for rep in $(seq 1 "$REPEATS"); do log "  rep $rep: $(rotate $((rep - 1)) $VARIANTS)"; done
  log "DRY_RUN=1: nothing was started, frozen or measured"
  exit 0
fi

# ---- 4. Helpers ----------------------------------------------------------------------
prom() {
  curl -fsS --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode "query=$1" --data-urlencode "time=$2" 2>/dev/null \
    | jq -r '.data.result[0].value[1] // empty' 2>/dev/null | awk '{ if ($1 == "NaN") print ""; else printf "%.4g", $1 }'
}
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }
listener_pid() { ss -Htlnp "( sport = :$1 )" 2>/dev/null | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2 || true; }
admin_env() { ( set -a; . "$REPO/services/admin-api/.env"; set +a; echo "$ADMIN_API_KEY" ); }
ADMIN_KEY=""
set_limits() {   # set_limits <rate> <burst>
  curl -fsS -X PUT "$ADMIN_URL/v1/admin/tenants/$TENANT/limits" -H "Authorization: Bearer $ADMIN_KEY" -H 'content-type: application/json' \
    -d "{\"rate_per_s\":$1,\"burst\":$2,\"max_payload_bytes\":4096,\"max_inflight\":10000,\"action_rate_per_min\":60,\"action_concurrency\":4,\"max_rules\":100}" >/dev/null
}

preflight() {
  for c in node jq curl python3 taskset ss k6 docker; do command -v "$c" >/dev/null || die "'$c' not found"; done
  [ -x "$RUNNER" ] || die "$RUNNER missing or not executable"
  [ -f "$REPO/services/ingest-api/dist/main.js" ] || die "ingest-api is not built: pnpm --filter ingest-api build"
  local p; for p in "${ports[@]}"; do [ -z "$(ss -Htln "( sport = :$p )")" ] || die "something already listens on :$p (make api-multi-stop?)"; done
  [ -n "$(listener_pid "$RELAY_PORT")" ] || die "no outbox-relay listening on :$RELAY_PORT (make up / make relay-start)"
  curl -fsS --max-time 3 "$ADMIN_URL/healthz" >/dev/null || die "admin-api not reachable at $ADMIN_URL (make up)"
  docker exec ep-redis-cache redis-cli -p 6390 PING >/dev/null || die "ep-redis-cache not reachable (make up)"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null || log "WARN: Prometheus not ready: the server-side lag columns stay empty"
}

env_snapshot() {
  {
    echo "experiment: $EXP_ID   date: $(date -Is)"
    echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
    echo "kernel: $(uname -r)   cpus: $(nproc)   node: $(node -v)   k6: $(k6 version 2>/dev/null | head -1)"
    echo "nodes: :${ports[0]} on ${cpus[0]}, :${ports[1]} on ${cpus[1]}; AUTH_SOURCE=postgres, CACHE_MODE default (full), CFG_TTL_JITTER default 0.2"
    echo "relay: pid $(listener_pid "$RELAY_PORT") on :$RELAY_PORT"
    echo "settings: VARIANTS=[$VARIANTS] REPEATS=$REPEATS DURATION=$DURATION RATE=$RATE CHANGE_AT=$CHANGE_AT DELAY=$DELAY limits $OLD_RATE/$OLD_BURST -> $NEW_RATE/$NEW_BURST GAP=$GAP"
  } > "$OUT/env.txt"
}

seed_tenant() (
  set -a; . "$REPO/infra/compose/.env"; set +a
  docker exec ep-postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -qc "INSERT INTO tenants (tenant_id, name) VALUES ('$TENANT','$TENANT') ON CONFLICT DO NOTHING"
  mkdir -p "$(dirname "$KEYS_FILE")"
  echo "R7_KEY=$(curl -fsS -X POST "$ADMIN_URL/v1/admin/tenants/$TENANT/api-keys" -H "Authorization: Bearer $ADMIN_KEY" \
    -H 'content-type: application/json' -d '{"label":"r7"}' | jq -r .api_key)" >"$KEYS_FILE"
)

# ---- 5. Servers and the relay ---------------------------------------------------------
variant_env() {
  case "$1" in
    on|delayed) echo "CFG_INVALIDATION=on" ;;
    lost-ttl30) echo "CFG_INVALIDATION=off CFG_TTL_MS=30000" ;;
    lost-ttl10) echo "CFG_INVALIDATION=off CFG_TTL_MS=10000" ;;
    *) die "unknown variant $1" ;;
  esac
}
start_nodes() {
  stop_nodes
  local i
  for i in 0 1; do
    env $(variant_env "$1") AUTH_SOURCE=postgres PORT="${ports[$i]}" SERVER_CPUS="${cpus[$i]}" \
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
RELAY_PID=""; FROZEN=0; THAW_PID=""
freeze_relay() { RELAY_PID=$(listener_pid "$RELAY_PORT"); [ -n "$RELAY_PID" ] || die "relay gone"; kill -STOP "$RELAY_PID"; FROZEN=1; }
thaw_relay() { [ "$FROZEN" = 1 ] && [ -n "$RELAY_PID" ] && kill -CONT "$RELAY_PID" 2>/dev/null; FROZEN=0; }
cleanup() {
  [ -n "$THAW_PID" ] && kill "$THAW_PID" 2>/dev/null
  # never leave the outbox relay frozen: every admin change of the pipeline would wait behind it
  [ -n "$RELAY_PID" ] && kill -CONT "$RELAY_PID" 2>/dev/null
  stop_nodes
}
trap cleanup EXIT

# ---- 6. One run -----------------------------------------------------------------------
run_k6() {   # run_k6 <variant> <testid>
  ( cd "$K6_DIR" && env RESULTS_NAME="$RESULTS_NAME" RESULTS_ROOT="$HERE/results" LABEL="$2" REPS=1 \
      SCRIPT="stage-5/R7/script.js" ROUTE="$ROUTE" BASE_URL="http://localhost:${ports[0]}" URLS="$URLS" \
      RATE="$RATE" DURATION="$DURATION" CHANGE_AT="$CHANGE_AT" NEW_RATE="$NEW_RATE" NEW_BURST="$NEW_BURST" \
      VARIANT="$1" R7_KEY="$R7_KEY" ADMIN_URL="$ADMIN_URL" ADMIN_KEY="$ADMIN_KEY" ./runner.sh )
}

EXTRAS=()
collect_after_run() {   # collect_after_run <t0> <t1> <json> <thaw_ms|"">
  local t0=$1 t1=$2 j=$3 thaw=$4 w inst ch o1 o2 d1 d2 okafter ideal
  w="$(( t1 - t0 ))s"; inst="job=\"eventpulse-nodejs\",instance=~\".*:(${ports[0]}|${ports[1]})\""
  m() { jq -r --arg k "$1" --arg f "$2" '.metrics[$k][$f] // empty' "$j" | awk '{ if ($1 != "") printf "%.0f", $1 }'; }
  ch=$(m r7_change_epoch max)
  o1=$(m "r7_old_epoch{node:${ports[0]}}" max); o2=$(m "r7_old_epoch{node:${ports[1]}}" max)
  d1=$(m "r7_429_epoch{node:${ports[0]}}" min); d2=$(m "r7_429_epoch{node:${ports[1]}}" min)
  rel() { [ -n "$ch" ] && [ -n "$1" ] && echo $(( $1 - ch )) || echo "$2"; }   # ms after the change
  okafter=$(jq -r '.metrics.r7_ok_after.count // 0' "$j")
  ideal=$(( NEW_BURST + NEW_RATE * (D - CHANGE_AT) ))   # what the new limit allows after the change, both nodes together
  EXTRAS=(
    --extra "stale_ms_${ports[0]}=$(rel "$o1" 0)" --extra "stale_ms_${ports[1]}=$(rel "$o2" 0)"
    --extra "first429_ms_${ports[0]}=$(rel "$d1" "")" --extra "first429_ms_${ports[1]}=$(rel "$d2" "")"
    --extra "relay_paused_ms=$([ -n "$thaw" ] && [ -n "$ch" ] && echo $(( thaw - ch )) || echo "")"
    --extra "ok_after=$okafter" --extra "excess=$(( okafter - ideal ))"
    --extra "inval_lag_p99_ms=$(prom "1000 * histogram_quantile(0.99, sum by (le) (increase(ep_cache_invalidation_lag_seconds_bucket{$inst}[$w])))" "$t1")"
    --extra "inval_events=$(prom "sum(increase(ep_cache_invalidation_events_total{$inst}[$w]))" "$t1")"
    --extra "cfg_loads=$(prom "sum(increase(ep_cache_origin_loads_total{cache=\"cfg\",$inst}[$w]))" "$t1")"
  )
}

one_run() {   # one_run <variant> <rep>
  local v=$1 rep=$2 testid t0 t1 st=ok j thaw=""
  testid="r7-${v}-n${rep}"
  log "  $testid"
  set_limits "$OLD_RATE" "$OLD_BURST"
  docker exec ep-redis-cache redis-cli -p 6390 DEL "cfg:$TENANT" >/dev/null || true
  start_nodes "$v"
  sleep "$GAP"   # the restore's config.changed has passed; the bucket is full
  rm -f "$OUT/thaw-$testid.ms"
  if [ "$v" = delayed ]; then
    freeze_relay
    ( sleep $(( K6_START_S + CHANGE_AT + DELAY )); kill -CONT "$RELAY_PID" 2>/dev/null && date +%s%3N >"$OUT/thaw-$testid.ms" ) &
    THAW_PID=$!
  fi
  t0=$(date +%s)
  run_k6 "$v" "$testid" || st=FAILED   # thresholds on empty sub-metrics may fail: expected
  t1=$(date +%s)
  if [ -n "$THAW_PID" ]; then wait "$THAW_PID" 2>/dev/null || true; THAW_PID=""; thaw_relay; fi
  [ -f "$OUT/thaw-$testid.ms" ] && thaw=$(cat "$OUT/thaw-$testid.ms")
  record "$testid" measured "$t0" "$t1" "$st"
  sleep 3
  j=$(find "$OUT" -name "${testid}_*-lap.json" 2>/dev/null | sort | tail -1)
  if [ -n "$j" ]; then
    collect_after_run "$t0" "$t1" "$j" "$thaw"
    python3 "$ANALYZE" row --json "$j" --testid "$testid" --phase measured --rate "$RATE" --var "variant=$v" \
      --ok-code 202 --fail-code 429 --err-limit-pct 100 "${EXTRAS[@]}" --out "$SUMMARY_TSV" \
      || log "WARN: analyze.py failed for $testid"
  fi
  stop_nodes
}

# ---- 7. Main -------------------------------------------------------------------------
preflight
mkdir -p "$OUT"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
env_snapshot
ADMIN_KEY=$(admin_env); [ -n "$ADMIN_KEY" ] || die "ADMIN_API_KEY missing in services/admin-api/.env"
seed_tenant; . "$KEYS_FILE"
for rep in $(seq 1 "$REPEATS"); do
  for v in $(rotate $((rep - 1)) $VARIANTS); do one_run "$v" "$rep"; done
done
set_limits "$OLD_RATE" "$OLD_BURST"

[ -s "$SUMMARY_TSV" ] && python3 "$ANALYZE" table "$SUMMARY_TSV"
log "done. Zoom Grafana to the windows in $RUNS_TSV."
