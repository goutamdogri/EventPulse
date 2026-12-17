#!/usr/bin/env bash
# S7 Redis resharding under load: TENANTS tenants send events above their rate limit through two ingest-api
# processes (:8001, :8002); during the run the Redis rings change: at ADD_AT a node joins both rings (redis-rl-4 to
# the limiter ring, redis-cache-3 to the cache ring), at REMOVE_AT it leaves again. Variants = the ring strategy of
# the ingest processes (RING_STRATEGY) and how the node leaves:
#   none       no ring change (the control run)
#   immediate  moved keys are just looked up on the new owner: limiter buckets start full, cache entries cold;
#              removal: ring remove --force
#   dual-read  during RING_DUAL_READ_WINDOW_MS the previous owner is asked: buckets are moved (migrate-in), cache
#              entries read from it; removal: ring remove --force (the old node still answers in the window)
#   drain      like dual-read for the add; removal: ring drain --move --remove (the mover copies every key first)
# Measured per window (steady, after_add, after_remove): accepted vs limited requests (over-admission), limiter
# state resets / migrations, cache L2 hit ratio, origin loads, Postgres transactions, p99, errors.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh
#         VARIANTS="immediate" REPEATS=1 TENANTS=40 RESULTS_NAME=s7-trial ./run.sh     plumbing trial (~4 min)
#         ./run.sh                                                                     the full experiment (~42 min)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="S7"
RESULTS_NAME="${RESULTS_NAME:-s7-$(date +%Y%m%d-%H%M)}"
VARIANTS="${VARIANTS:-none immediate dual-read drain}"
REPEATS="${REPEATS:-3}"
TENANTS="${TENANTS:-120}"                     # s7_t000 .. s7_t119
LIMIT_RATE="${LIMIT_RATE:-8}"; LIMIT_BURST="${LIMIT_BURST:-24}"   # each tenant's limits (token bucket)
RATE_PER_TENANT="${RATE_PER_TENANT:-12}"      # what each tenant sends: 1.5x its limit, so its bucket stays near empty
ADD_AT_S="${ADD_AT_S:-30}"; REMOVE_AT_S="${REMOVE_AT_S:-105}"; DURATION_S="${DURATION_S:-165}"; WINDOW_S="${WINDOW_S:-15}"
DUAL_READ_WINDOW_MS="${DUAL_READ_WINDOW_MS:-60000}"   # RING_DUAL_READ_WINDOW_MS (the default); REMOVE_AT - ADD_AT > it
CACHE_L1="${CACHE_L1:-16}"                    # CACHE_L1_MAX_ENTRIES: smaller than TENANTS, so lookups reach the L2 ring
RING_POLL_MS="${RING_POLL_MS:-2000}"
PORTS="${PORTS:-8001 8002}"                   # scraped by Prometheus job eventpulse-nodejs (1 s)
SERVER_CPUS="${SERVER_CPUS:-0,6}"; K6_CPUS="${K6_CPUS:-3,9,4,10}"
LIMITER_NODE="${LIMITER_NODE:-redis-rl-4}"; CACHE_NODE="${CACHE_NODE:-redis-cache-3}"
TOPIC="${TOPIC:-s7-events}"                   # its own topic: the test events do not reach the sinks
GAP="${GAP:-10}"; WARM_S="${WARM_S:-5}"
ADMIN_URL="${ADMIN_URL:-http://localhost:8020}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
DRY_RUN="${DRY_RUN:-0}"

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
API_DIR="$REPO/services/ingest-api"
TENANTS_ENV="$REPO/.run/s7-tenants.env"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[s7 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for v in $VARIANTS; do [[ "$v" =~ ^(none|immediate|dual-read|drain)$ ]] || die "unknown variant '$v'"; done
[ $(( REMOVE_AT_S - ADD_AT_S )) -gt $(( DUAL_READ_WINDOW_MS / 1000 )) ] || die "REMOVE_AT_S - ADD_AT_S must exceed the dual-read window ($(( DUAL_READ_WINDOW_MS / 1000 )) s): the two changes would overlap"

# ---- 3. Plan -----------------------------------------------------------------------------------------------------
n_v=$(wc -w <<<"$VARIANTS"); per_run=$(( DURATION_S + GAP + WARM_S + 30 ))
log "S7 plan: $TENANTS tenants (limit $LIMIT_RATE/s burst $LIMIT_BURST) sending $RATE_PER_TENANT/s each = $(( TENANTS * RATE_PER_TENANT )) req/s through ingest-api on [$PORTS]"
log "  t=${ADD_AT_S}s add $LIMITER_NODE + $CACHE_NODE, t=${REMOVE_AT_S}s remove them, ${DURATION_S}s per run; L1 $CACHE_L1 entries, dual-read window ${DUAL_READ_WINDOW_MS} ms"
log "  variants [$VARIANTS] x $REPEATS repeats = $(( n_v * REPEATS )) runs, about $(( n_v * REPEATS * per_run / 60 )) min; results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  rep $r: $(rotate $((r - 1)) $VARIANTS)"; done
  log "  every run: ring reset, FLUSHALL on the ring nodes, two fresh ingest-api processes with RING_STRATEGY=<variant>"
  log "DRY_RUN=1: nothing was started or measured"
  exit 0
fi

# ---- 4. Helpers --------------------------------------------------------------------------------------------------
set -a; . "$REPO/infra/compose/.env"; [ -f "$REPO/services/admin-api/.env" ] && . "$REPO/services/admin-api/.env"; set +a
: "${ADMIN_API_KEY:?ADMIN_API_KEY missing (services/admin-api/.env)}"
K_BROKERS="${KAFKA_BROKERS:-localhost:9092,localhost:9094,localhost:9096}"

prom() {
  curl -fsS --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode "query=$1" --data-urlencode "time=$2" 2>/dev/null \
    | jq -r '.data.result[0].value[1] // empty' 2>/dev/null | awk '{ if ($1 == "NaN") print ""; else printf "%.6g", $1 }'
}
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }
admin() { curl -fsS -X "$1" "$ADMIN_URL$2" -H "Authorization: Bearer $ADMIN_API_KEY" -H 'content-type: application/json' ${3:+-d "$3"}; }
ringcli() { (cd "$REPO" && node --env-file-if-exists=infra/compose/.env tools/shard-migrator/src/cli.ts ring "$@"); }
live_broker() { docker ps --format '{{.Names}}' | grep -E '^ep-kafka[0-9]+$' | sort | head -1; }
kt() { timeout 30 docker exec "$(live_broker)" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 "$@"; }
RING_NODES="redis-rl-1:6401 redis-rl-2:6402 redis-rl-3:6403 redis-rl-4:6404 redis-cache-1:6411 redis-cache-2:6412 redis-cache-3:6413"

preflight() {
  for c in docker node k6 jq curl taskset python3 ss; do command -v "$c" >/dev/null || die "'$c' not found"; done
  [ -f "$API_DIR/dist/main.js" ] || die "$API_DIR/dist/main.js missing: pnpm --filter @eventpulse/ingest-api build"
  [ -f "$API_DIR/.env" ] || die "services/ingest-api/.env missing"
  for p in $PORTS; do ss -ltn "sport = :$p" | grep -q LISTEN && die "something already listens on :$p (make api-multi? stop it first)"; done
  for nd in $RING_NODES; do
    docker exec "ep-${nd%%:*}" redis-cli -p "${nd##*:}" PING >/dev/null 2>&1 || die "ep-${nd%%:*} not answering (make up starts the ring nodes, spares included)"
  done
  curl -fsS --max-time 3 "$ADMIN_URL/healthz" >/dev/null || die "admin-api not reachable at $ADMIN_URL (make up)"
  [ -n "$(live_broker)" ] || die "no Kafka broker running (make up)"
  (cd "$REPO" && pnpm --filter @eventpulse/shard-migrator -s build:deps >/dev/null) || die "shard-migrator dependencies did not build"
  ringcli show >/dev/null || die "shard-migrator ring show failed (pg-directory up? make directory-seed)"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null || log "WARN: Prometheus not ready: the Prometheus columns stay empty"
}

# tenants s7_tNNN with their limits and one API key each, once (the keys are kept in .run/s7-tenants.env)
seed_tenants() {
  if [ -f "$TENANTS_ENV" ] && grep -q "^S7_SEED=$TENANTS/$LIMIT_RATE/$LIMIT_BURST$" "$TENANTS_ENV"; then log "tenants: reusing $TENANTS_ENV"; return; fi
  log "seeding $TENANTS tenants (limit $LIMIT_RATE/s, burst $LIMIT_BURST) through admin-api"
  local keys=() t i
  for i in $(seq 0 $(( TENANTS - 1 ))); do
    t=$(printf 's7_t%03d' "$i")
    admin POST /v1/admin/tenants "{\"tenant_id\":\"$t\"}" >/dev/null
    admin PUT "/v1/admin/tenants/$t/limits" "$(printf '{"rate_per_s":%s,"burst":%s,"max_payload_bytes":4096,"max_inflight":64,"action_rate_per_min":60,"action_concurrency":4,"max_rules":100}' "$LIMIT_RATE" "$LIMIT_BURST")" >/dev/null
    keys+=("$(admin POST "/v1/admin/tenants/$t/api-keys" '{"label":"s7"}' | jq -r .api_key)")
  done
  mkdir -p "$(dirname "$TENANTS_ENV")"
  { echo "S7_SEED=$TENANTS/$LIMIT_RATE/$LIMIT_BURST"; echo "S7_KEYS=$(IFS=,; echo "${keys[*]}")"; } >"$TENANTS_ENV"
}

ensure_topic() {
  kt --list 2>/dev/null | grep -qx "$TOPIC" && return 0
  kt --create --topic "$TOPIC" --partitions 6 --replication-factor 3 --config min.insync.replicas=2 --config retention.ms=3600000 >/dev/null \
    || die "could not create topic $TOPIC"
}

# Expected moved tenants (the ring library, the same placement the services use): routing key = the tenant id
moved_tenants() {   # moved_tenants <ring nodes before, comma> <after>
  node -e '
    const { HashRing } = require(process.argv[1]);
    const mk = (s) => { const r = new HashRing({ vnodesPerWeight: 256 }); s.split(",").forEach((id) => r.add({ id })); return r; };
    const a = mk(process.argv[2]), b = mk(process.argv[3]); let n = 0;
    for (let i = 0; i < Number(process.argv[4]); i++) { const t = "s7_t" + String(i).padStart(3, "0"); if (a.lookup(t) !== b.lookup(t)) n++; }
    console.log(n);' "$REPO/packages/hashring/dist/index.js" "$1" "$2" "$TENANTS"
}

SERVER_PIDS=()
start_servers() {   # start_servers <strategy> <testid>
  stop_servers
  local p
  for p in $PORTS; do
    ( cd "$API_DIR" && exec env PORT="$p" KAFKA_BROKERS="$K_BROKERS" KAFKA_TOPIC="$TOPIC" AUTH_SOURCE=postgres \
        REDIS_RINGS=on RING_STRATEGY="$1" RING_DUAL_READ_WINDOW_MS="$DUAL_READ_WINDOW_MS" RING_POLL_MS="$RING_POLL_MS" \
        RATE_LIMIT_ENABLED=true LIMITER_ALGORITHM=token LIMITER_MODE=direct CACHE_L1_MAX_ENTRIES="$CACHE_L1" \
        taskset -c "$SERVER_CPUS" node --env-file=.env dist/main.js ) >"$OUT/runs/$2.server-$p.out" 2>&1 &
    SERVER_PIDS+=($!)
  done
  for p in $PORTS; do
    for _ in $(seq 1 40); do curl -fsS --max-time 2 "http://localhost:$p/readyz" >/dev/null 2>&1 && continue 2; sleep 1; done
    die "ingest-api on :$p not ready (see $OUT/runs/$2.server-$p.out)"
  done
}
stop_servers() {
  local p
  for p in "${SERVER_PIDS[@]}"; do kill "$p" 2>/dev/null || true; done
  for p in "${SERVER_PIDS[@]}"; do wait "$p" 2>/dev/null || true; done
  SERVER_PIDS=()
}

reset_rings() {
  ringcli reset >/dev/null || die "ring reset failed"
  local nd
  for nd in $RING_NODES; do docker exec "ep-${nd%%:*}" redis-cli -p "${nd##*:}" FLUSHALL >/dev/null; done
}

cleanup() {
  stop_servers
  log "rings back to the seed nodes (ring reset); the ring nodes keep whatever the last run left in them"
  ringcli reset >/dev/null 2>&1 || log "WARN: ring reset failed: run make ring-reset"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

env_snapshot() {
  {
    echo "experiment: $EXP_ID   date: $(date -Is)"
    echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
    echo "kernel: $(uname -r)   node: $(node -v)   k6: $(k6 version | head -1)"
    echo "ingest-api: built $(date -r "$API_DIR/dist/main.js" -Is), processes on [$PORTS] cpus $SERVER_CPUS; k6 cpus $K6_CPUS"
    echo "rings (seed): $(ringcli show 2>/dev/null | tr -s ' ' | head -12 | tr '\n' ';')"
    echo "settings: VARIANTS=[$VARIANTS] REPEATS=$REPEATS TENANTS=$TENANTS LIMIT=$LIMIT_RATE/s burst $LIMIT_BURST RATE_PER_TENANT=$RATE_PER_TENANT"
    echo "          ADD_AT_S=$ADD_AT_S REMOVE_AT_S=$REMOVE_AT_S DURATION_S=$DURATION_S WINDOW_S=$WINDOW_S DUAL_READ_WINDOW_MS=$DUAL_READ_WINDOW_MS"
    echo "          CACHE_L1=$CACHE_L1 RING_POLL_MS=$RING_POLL_MS LIMITER_NODE=$LIMITER_NODE CACHE_NODE=$CACHE_NODE TOPIC=$TOPIC"
    echo "expected moved tenants (limiter ring, 3 -> 4 nodes): $(moved_tenants redis-rl-1,redis-rl-2,redis-rl-3 "redis-rl-1,redis-rl-2,redis-rl-3,$LIMITER_NODE") of $TENANTS"
  } > "$OUT/env.txt"
}

# one number for a window ending at <end> of length WINDOW_S
win() { prom "$1" "$2"; }
W="${WINDOW_S}s"
OUR='tenant=~"s7_t.*"'
window_cols() {   # window_cols <name> <end epoch>  -> --extra arguments
  local n=$1 e=$2
  echo "--extra ${n}_allowed=$(win "sum(increase(ep_ratelimit_requests_total{$OUR,decision=\"allowed\"}[$W]))" "$e")"
  echo "--extra ${n}_l2_hit_ratio=$(win "sum(increase(ep_cache_requests_total{job=\"eventpulse-nodejs\",level=\"l2\",result=\"hit\"}[$W])) / sum(increase(ep_cache_requests_total{job=\"eventpulse-nodejs\",level=\"l2\"}[$W]))" "$e")"
  echo "--extra ${n}_origin_loads=$(win "sum(increase(ep_cache_origin_loads_total{job=\"eventpulse-nodejs\"}[$W]))" "$e")"
  echo "--extra ${n}_pg_xacts=$(win "sum(increase(pg_stat_database_xact_commit{job=~\"postgres|postgres-stage6\",datname!~\"template.*\"}[$W]))" "$e")"
  echo "--extra ${n}_5xx=$(win "sum(increase(http_requests_total{job=\"eventpulse-nodejs\",status=~\"5..\"}[$W]))" "$e")"
}

run_one() {   # run_one <variant> <rep>
  local v=$1 rep=$2 testid="s7-$1-n$2" t0 t1 st=ok strategy
  strategy=$v; [ "$v" = none ] && strategy=dual-read
  log "  $testid  (RING_STRATEGY=$strategy)"
  reset_rings
  start_servers "$strategy" "$testid"
  sleep "$WARM_S"
  t0=$(date +%s)
  # the ring changes, on time, in the background while k6 runs
  (
    sleep "$ADD_AT_S"
    if [ "$v" != none ]; then
      ringcli add --ring limiter --node "$LIMITER_NODE" && ringcli add --ring cache --node "$CACHE_NODE"
      echo "add done at $(date +%s.%N)"
    fi
    sleep $(( REMOVE_AT_S - ADD_AT_S ))
    case $v in
      none) ;;
      drain) ringcli drain --ring limiter --node "$LIMITER_NODE" --move --remove && ringcli drain --ring cache --node "$CACHE_NODE" --move --remove ;;
      *) ringcli remove --ring limiter --node "$LIMITER_NODE" --force && ringcli remove --ring cache --node "$CACHE_NODE" --force ;;
    esac
    [ "$v" != none ] && echo "remove done at $(date +%s.%N)"
  ) >"$OUT/runs/$testid.ring.log" 2>&1 &
  local rpid=$!
  BASE_URLS=$(for p in $PORTS; do printf 'http://localhost:%s,' "$p"; done | sed 's/,$//') \
  KEYS="$S7_KEYS" RATE_PER_TENANT="$RATE_PER_TENANT" DURATION_S="$DURATION_S" ADD_AT_S="$ADD_AT_S" REMOVE_AT_S="$REMOVE_AT_S" \
  WINDOW_S="$WINDOW_S" SUMMARY="$OUT/runs/$testid.k6.json" \
    taskset -c "$K6_CPUS" k6 run --quiet --no-usage-report "$HERE/script.js" >"$OUT/runs/$testid.k6.out" 2>&1 || st=K6_FAILED
  wait "$rpid" || st=RING_FAILED
  t1=$(date +%s)
  record "$testid" "$v" "$t0" "$t1" "$st"
  sleep 3   # last scrape
  stop_servers

  # summary row: k6 per window + Prometheus per window
  local a=$(( t0 + ADD_AT_S )) r=$(( t0 + REMOVE_AT_S ))
  jq -c --arg t "$testid" --arg v "$v" --arg st "$st" --argjson moved "$(moved_tenants redis-rl-1,redis-rl-2,redis-rl-3 "redis-rl-1,redis-rl-2,redis-rl-3,$LIMITER_NODE")" \
    --argjson burst "$LIMIT_BURST" '
    def w(n): .windows[n] // {};
    {testid:$t, phase:"reshard", variant:$v,
     steady_requests: w("steady").requests, steady_accepted: w("steady").accepted, steady_p99_ms: w("steady").p99_ms,
     add_accepted: w("after_add").accepted, add_limited: w("after_add").limited, add_p99_ms: w("after_add").p99_ms, add_5xx: w("after_add").server_5xx,
     remove_accepted: w("after_remove").accepted, remove_limited: w("after_remove").limited, remove_p99_ms: w("after_remove").p99_ms, remove_5xx: w("after_remove").server_5xx,
     errors_total: ([.windows[] | (.server_5xx // 0) + (.error // 0)] | add), dropped_iterations,
     moved_tenants_expected: $moved, immediate_excess_expected: ($moved * $burst), verdict: $st}' \
    "$OUT/runs/$testid.k6.json" >"$OUT/runs/$testid.json" 2>/dev/null || { log "WARN: no k6 summary for $testid"; return 0; }
  # shellcheck disable=SC2046
  python3 "$ANALYZE" jsonrow --json "$OUT/runs/$testid.json" --out "$OUT/summary.tsv" \
    $(window_cols pre_add "$a") $(window_cols add "$(( a + WINDOW_S ))") $(window_cols pre_remove "$r") $(window_cols remove "$(( r + WINDOW_S ))") \
    --extra "state_reset=$(prom "sum(increase(ep_limiter_state_reset_total{job=\"eventpulse-nodejs\"}[$(( t1 - t0 ))s]))" "$t1")" \
    --extra "state_migrated=$(prom "sum(increase(ep_limiter_state_migrated_total{job=\"eventpulse-nodejs\",result=\"migrated\"}[$(( t1 - t0 ))s]))" "$t1")" \
    --extra "cache_fallback_hit=$(prom "sum(increase(ep_cache_l2_reshard_fallback_total{job=\"eventpulse-nodejs\",result=\"hit\"}[$(( t1 - t0 ))s]))" "$t1")" \
    --extra "max_tenant_allowed_add=$(prom "max(increase(ep_ratelimit_requests_total{$OUR,decision=\"allowed\"}[$W]))" "$(( a + WINDOW_S ))")" \
    || log "WARN: analyze.py failed for $testid"
}

# ---- 5. Main -----------------------------------------------------------------------------------------------------
mkdir -p "$OUT/runs"
preflight
seed_tenants
set -a; . "$TENANTS_ENV"; set +a
ensure_topic
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
env_snapshot
for rep in $(seq 1 "$REPEATS"); do
  for v in $(rotate $((rep - 1)) $VARIANTS); do run_one "$v" "$rep"; sleep "$GAP"; done
done

[ -s "$OUT/summary.tsv" ] && { echo; python3 "$ANALYZE" table --all "$OUT/summary.tsv"; }
log "done. Zoom Grafana to the windows in $RUNS_TSV."
