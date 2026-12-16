#!/usr/bin/env bash
# S2 Transaction pooling pitfalls: four application patterns that depend on a Postgres SESSION, run through PgBouncer
# in transaction mode (a server connection per transaction), in session mode (a server connection per client), and
# directly against Postgres (the control):
#   prepared   named prepared statements, same name with two different texts (max_prepared_statements 200 vs 0)
#   set        session SET (a custom setting and statement_timeout), with server_reset_query_always 0 vs 1
#   advisory   leader election with a session advisory lock vs a transaction-scoped (xact) advisory lock
#   idle_tx    clients idle inside a transaction pin server connections: 0 / 2 / 5 stuck clients on a pool of 5,
#              with PgBouncer's idle_transaction_timeout off vs 10 s
# Measured: errors by type, wrong results, leaked and lost session state, two leaders at once, advisory locks left
# behind after every client disconnected, and the latency / errors of well-behaved clients while the pool starves.
#
# The load is the Node driver next to this file (driver.mjs, node-postgres = the library the services use), not k6:
# these are protocol-level behaviours (Parse/Bind, SET, locks) that k6 cannot produce. It reuses S1's experiment-only
# Postgres and PgBouncer (compose profile s1); S2 only passes other PgBouncer settings when it recreates it.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh                                            print the plan, start nothing
#         CASES=advisory REPEATS=1 RESULTS_NAME=s2-trial ./run.sh       plumbing trial (4 runs, ~2.5 min)
#         ./run.sh                                                      the full experiment (~40 min)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="S2"
RESULTS_NAME="${RESULTS_NAME:-s2-$(date +%Y%m%d-%H%M)}"
CASES="${CASES:-prepared set advisory idle_tx}"
REPEATS="${REPEATS:-3}"
DURATION="${DURATION:-20}"            # seconds per run of prepared / set / advisory
IDLE_DURATION="${IDLE_DURATION:-60}"  # seconds per idle_tx run
CLIENTS="${CLIENTS:-8}"               # prepared, set: client connections
WORKERS="${WORKERS:-6}"               # advisory: workers competing for the leader lock
POOL="${POOL:-2}"                     # transaction pool size for prepared / set / advisory (fewer than the clients,
                                      # so clients really share server connections)
SESSION_POOL="${SESSION_POOL:-10}"    # s1_session pool: >= CLIENTS and WORKERS, so session mode never queues
IDLE_POOL="${IDLE_POOL:-5}"           # idle_tx: transaction pool size
NORMAL_CLIENTS="${NORMAL_CLIENTS:-20}"; NORMAL_RATE="${NORMAL_RATE:-20}"   # idle_tx: 20 x 20 = 400 queries/s
STUCK_AT="${STUCK_AT:-10}"; STUCK_HOLD="${STUCK_HOLD:-40}"                # idle_tx: stuck from 10 s to 50 s
QUERY_WAIT_TIMEOUT="${QUERY_WAIT_TIMEOUT:-15}"   # PgBouncer fails a client that waited this long for a server conn
GAP="${GAP:-3}"
DRIVER_CPUS="${DRIVER_CPUS:-3,9,4,10}"
KEEP_STACK="${KEEP_STACK:-0}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
DRY_RUN="${DRY_RUN:-0}"

PG_CONTAINER=ep-pg-s1
PGB_CONTAINER=ep-pgbouncer-s1

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
DRIVER="$HERE/driver.mjs"
COMPOSE=(docker compose -f "$REPO/infra/compose/docker-compose.yml" --profile s1)
TEXTFILE_DIR="$REPO/infra/compose/textfile"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[s2 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for c in $CASES; do [[ "$c" =~ ^(prepared|set|advisory|idle_tx)$ ]] || die "unknown case '$c'"; done

# variants <case>: one word per run, "variant:mode:driver-args:pgbouncer-settings" with commas for spaces.
# PgBouncer settings: pool,max_prepared_statements,server_reset_query_always,idle_transaction_timeout
variants() {
  case $1 in
    prepared) echo "tx-mp200:transaction::$POOL,200,0,30"
              echo "tx-mp0:transaction::$POOL,0,0,30"
              echo "session:session::$POOL,200,0,30"
              echo "direct:direct::$POOL,200,0,30" ;;
    set)      echo "tx:transaction::$POOL,200,0,30"
              echo "tx-reset-always:transaction::$POOL,200,1,30"
              echo "session:session::$POOL,200,0,30"
              echo "direct:direct::$POOL,200,0,30" ;;
    advisory) echo "tx-session-lock:transaction:--lock-kind,session:$POOL,200,0,30"
              echo "tx-xact-lock:transaction:--lock-kind,xact:$POOL,200,0,30"
              echo "session-mode:session:--lock-kind,session:$POOL,200,0,30"
              echo "direct:direct:--lock-kind,session:$POOL,200,0,30" ;;
    # idle_transaction_timeout 0 = off. stuck0 is the baseline (no stuck client, so the timeout does not matter).
    idle_tx)  echo "stuck0:transaction:--stuck,0:$IDLE_POOL,200,0,0"
              echo "stuck2-off:transaction:--stuck,2:$IDLE_POOL,200,0,0"
              echo "stuck5-off:transaction:--stuck,5:$IDLE_POOL,200,0,0"
              echo "stuck2-t10:transaction:--stuck,2:$IDLE_POOL,200,0,10"
              echo "stuck5-t10:transaction:--stuck,5:$IDLE_POOL,200,0,10" ;;
  esac
}
dur_of() { [ "$1" = idle_tx ] && echo "$IDLE_DURATION" || echo "$DURATION"; }

# ---- 3. Plan -----------------------------------------------------------------------------------------------------
n_runs=0; secs=0
for c in $CASES; do n=$(variants "$c" | wc -l); n_runs=$(( n_runs + n * REPEATS )); secs=$(( secs + n * REPEATS * ($(dur_of "$c") + GAP + 12) )); done
log "S2 plan: driver on cpus $DRIVER_CPUS against $PGB_CONTAINER (transaction / session) and $PG_CONTAINER (direct)"
log "  prepared/set: $CLIENTS clients, advisory: $WORKERS workers, transaction pool $POOL, session pool $SESSION_POOL, ${DURATION}s per run"
log "  idle_tx: $NORMAL_CLIENTS x $NORMAL_RATE/s normal clients, pool $IDLE_POOL, stuck from ${STUCK_AT}s for ${STUCK_HOLD}s, ${IDLE_DURATION}s per run; query_wait_timeout ${QUERY_WAIT_TIMEOUT}s"
for c in $CASES; do log "  $c: $(variants "$c" | cut -d: -f1 | tr '\n' ' ')"; done
log "  $REPEATS repeats, $n_runs runs, about $(( secs / 60 )) min; results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  for rep in $(seq 1 "$REPEATS"); do
    for c in $CASES; do log "  rep $rep $c: $(rotate $((rep - 1)) $(variants "$c" | cut -d: -f1))"; done
  done
  log "DRY_RUN=1: nothing was started or measured"
  exit 0
fi

# ---- 4. Helpers --------------------------------------------------------------------------------------------------
set -a; . "$REPO/infra/compose/.env"; set +a
export PGUSER="$POSTGRES_USER" PGPASSWORD="$POSTGRES_PASSWORD"   # read by node-postgres and psql, never on a command line

prom() {
  curl -fsS --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode "query=$1" --data-urlencode "time=$2" 2>/dev/null \
    | jq -r '.data.result[0].value[1] // empty' 2>/dev/null | awk '{ if ($1 == "NaN") print ""; else printf "%.6g", $1 }'
}
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }
ip_of() { docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}' "$1" | awk '{print $1}'; }
wait_healthy() {
  local s
  for _ in $(seq 1 60); do s=$(docker inspect -f '{{.State.Health.Status}}' "$1" 2>/dev/null || true); [ "$s" = healthy ] && return 0; sleep 1; done
  die "$1 did not become healthy (docker logs $1)"
}

preflight() {
  for c in docker node psql jq curl taskset python3 awk; do command -v "$c" >/dev/null || die "'$c' not found"; done
  [ -f "$REPO/infra/compose/.env" ] || die "infra/compose/.env missing"
  node -e "require('module').createRequire('$REPO/packages/pg/package.json')('pg')" 2>/dev/null \
    || die "node-postgres not installed (pnpm install at the repo root)"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null \
    || log "WARN: Prometheus not ready at $PROM_URL: the PgBouncer / Postgres columns stay empty"
}

env_snapshot() {
  {
    echo "experiment: $EXP_ID   date: $(date -Is)"
    echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
    echo "kernel: $(uname -r)   node: $(node -v)   pg (node-postgres): $(node -e "console.log(require('module').createRequire('$REPO/packages/pg/package.json')('pg/package.json').version)")"
    echo "postgres: $(psql -XAtq -h "$(ip_of "$PG_CONTAINER")" -d s1 -c 'SHOW server_version')   pgbouncer: $(docker inspect -f '{{.Config.Image}}' "$PGB_CONTAINER")"
    echo "settings: CASES=[$CASES] REPEATS=$REPEATS DURATION=$DURATION IDLE_DURATION=$IDLE_DURATION CLIENTS=$CLIENTS WORKERS=$WORKERS"
    echo "          POOL=$POOL SESSION_POOL=$SESSION_POOL IDLE_POOL=$IDLE_POOL NORMAL_CLIENTS=$NORMAL_CLIENTS NORMAL_RATE=$NORMAL_RATE"
    echo "          STUCK_AT=$STUCK_AT STUCK_HOLD=$STUCK_HOLD QUERY_WAIT_TIMEOUT=$QUERY_WAIT_TIMEOUT GAP=$GAP DRIVER_CPUS=$DRIVER_CPUS"
  } > "$OUT/env.txt"
}

ACT_EXP_PID=""
cleanup() {
  [ -n "$ACT_EXP_PID" ] && kill "$ACT_EXP_PID" 2>/dev/null || true
  wait 2>/dev/null || true
  rm -f "$TEXTFILE_DIR/ep_s2_driver.prom" "$TEXTFILE_DIR/ep_s2_driver.prom.tmp"
  if [ "$KEEP_STACK" != 1 ]; then
    log "stopping pg-s1, pgbouncer-s1 and its exporter (KEEP_STACK=1 keeps them)"
    "${COMPOSE[@]}" stop pgbouncer-exporter-s1 pgbouncer-s1 pg-s1 >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# restart_pgbouncer <pool> <max_prepared> <reset_always> <idle_tx_timeout>: a NEW PgBouncer with these settings.
# A fresh container per run also means: no server connection, prepared statement or leaked lock from the run before.
restart_pgbouncer() {
  S1_POOL_SIZE="$1" S1_MAX_PREPARED_STATEMENTS="$2" S1_SERVER_RESET_QUERY_ALWAYS="$3" S1_IDLE_TRANSACTION_TIMEOUT="$4" \
  S1_SESSION_POOL_SIZE="$SESSION_POOL" S1_QUERY_WAIT_TIMEOUT="$QUERY_WAIT_TIMEOUT" \
    "${COMPOSE[@]}" up -d --no-deps --force-recreate pgbouncer-s1 >/dev/null
  wait_healthy "$PGB_CONTAINER"
}

start_stack() {
  log "starting $PG_CONTAINER, $PGB_CONTAINER and its exporter (profile s1)"
  "${COMPOSE[@]}" up -d --no-deps pg-s1 >/dev/null
  wait_healthy "$PG_CONTAINER"
  restart_pgbouncer "$POOL" 200 0 30
  "${COMPOSE[@]}" up -d --no-deps pgbouncer-exporter-s1 >/dev/null
  # backends by state (idle in transaction!) and wait events, once a second (pg-activity-exporter.sh, added by S1)
  PGHOST="$(ip_of "$PG_CONTAINER")" PGPORT=5432 PGDATABASE=s1 OUT_NAME=ep_pg_activity_s1.prom \
    TEXTFILE_DIR="$TEXTFILE_DIR" "$REPO/infra/scripts/pg-activity-exporter.sh" 2>>"$OUT/exporters.log" &
  ACT_EXP_PID=$!
}

# ---- 5. One run --------------------------------------------------------------------------------------------------
EXTRAS=()
collect_after_run() {   # collect_after_run <db> <t0> <t1>
  local db=$1 a=$2 b=$3 w sel
  w="$(( b - a ))s"; sel="job=\"pgbouncer-s1\",database=\"$db\""
  EXTRAS=(
    --extra "pgb_client_parses=$(prom "sum(increase(pgbouncer_stats_totals_client_parses_total{$sel}[$w]))" "$b")"
    --extra "pgb_server_parses=$(prom "sum(increase(pgbouncer_stats_totals_server_parses_total{$sel}[$w]))" "$b")"
    --extra "cl_wait_max=$(prom "max_over_time(sum(pgbouncer_pools_client_waiting_connections{$sel})[$w:2s])" "$b")"
    --extra "maxwait_s=$(prom "max_over_time(max(pgbouncer_pools_client_maxwait_seconds{$sel})[$w:2s])" "$b")"
    --extra "sv_active_max=$(prom "max_over_time(sum(pgbouncer_pools_server_active_connections{$sel})[$w:2s])" "$b")"
    --extra "idle_in_tx_max=$(prom "max_over_time(sum(ep_pg_activity_backends{db=\"s1\",state=~\"idle in transaction.*\"})[$w:1s])" "$b")"
  )
}

one_run() {   # one_run <case> <variant word> <rep>
  local case=$1 rep=$3 variant mode dargs pgb pool mp ra itt testid t0 t1 st=ok d db
  IFS=: read -r variant mode dargs pgb <<<"$2"
  IFS=, read -r pool mp ra itt <<<"$pgb"
  d=$(dur_of "$case")
  testid="s2-${case}-${variant}-n${rep}"
  log "  $testid  (pool $pool, max_prepared_statements $mp, server_reset_query_always $ra, idle_transaction_timeout $itt; ${d}s)"
  restart_pgbouncer "$pool" "$mp" "$ra" "$itt"
  sleep "$GAP"
  db=s1; [ "$mode" = session ] && db=s1_session
  t0=$(date +%s)
  # shellcheck disable=SC2086  # the driver arguments are meant to split on the commas turned into spaces
  PG_HOST="$(ip_of "$PG_CONTAINER")" PG_PORT=5432 PGB_HOST="$(ip_of "$PGB_CONTAINER")" PGB_PORT=6432 \
    taskset -c "$DRIVER_CPUS" node "$DRIVER" --case "$case" --variant "$variant" --mode "$mode" --testid "$testid" \
      --duration "$d" --clients "$CLIENTS" --workers "$WORKERS" --normal-clients "$NORMAL_CLIENTS" \
      --normal-rate "$NORMAL_RATE" --stuck-at "$STUCK_AT" --stuck-hold "$STUCK_HOLD" ${dargs//,/ } \
      --textfile "$TEXTFILE_DIR/ep_s2_driver.prom" --out "$OUT/runs/$testid.json" 2>>"$OUT/driver.log" \
    || st=FAILED
  t1=$(date +%s)
  record "$testid" "$case" "$t0" "$t1" "$st"
  sleep 3   # one more PgBouncer scrape (2 s) before the window is read
  if [ -s "$OUT/runs/$testid.json" ]; then
    collect_after_run "$db" "$t0" "$t1"
    python3 "$ANALYZE" jsonrow --json "$OUT/runs/$testid.json" "${EXTRAS[@]}" --out "$OUT/summary-$case.tsv" \
      || log "WARN: analyze.py failed for $testid"
  else
    log "WARN: $testid produced no result (see $OUT/driver.log)"
  fi
}

# ---- 6. Main -----------------------------------------------------------------------------------------------------
preflight
mkdir -p "$OUT/runs"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
start_stack
env_snapshot
for rep in $(seq 1 "$REPEATS"); do
  for c in $CASES; do
    for v in $(rotate $((rep - 1)) $(variants "$c")); do one_run "$c" "$v" "$rep"; done
  done
done

for c in $CASES; do
  [ -s "$OUT/summary-$c.tsv" ] && { echo; log "summary-$c.tsv"; python3 "$ANALYZE" table --all "$OUT/summary-$c.tsv"; }
done
log "done. Zoom Grafana to the windows in $RUNS_TSV."
