#!/usr/bin/env bash
# S3 Replica lag and failover, on the REAL core pair (ep-postgres primary, ep-postgres-replica hot standby) that
# admin-api and every service use, in four parts:
#   lag       a write burst (pgbench, 2 / 8 / 32 clients) through PgBouncer: how far behind the replica falls, and how
#             long it needs to catch up after the burst
#   conflict  a long REPEATABLE READ query on the replica while the primary updates + VACUUMs the same table:
#             hot_standby_feedback off / on and max_standby_streaming_delay 30 s / 5 s (the replica is recreated with
#             those settings, then put back)
#   ryw       read your own write: insert on the primary, read on the replica after 0 / 5 / 20 / 100 ms; and through
#             admin-api (PUT limits, then GET by default vs ?consistency=eventual), each without and with a write burst
#   failover  a writer at 200 inserts/s through PgBouncer while the primary is failed over by scripts/pg-failover.sh:
#             a planned switch (clean stop) vs a crash (docker kill, then promote); then the old primary is started
#             to check it is FENCED, rejoined with pg_rewind, and the pair is failed BACK so postgres is primary again
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh
#         PARTS=ryw REPEATS=1 RESULTS_NAME=s3-trial ./run.sh     plumbing trial (12 short runs, ~5 min, no failover)
#         ./run.sh                                               the full experiment (~65 min)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="S3"
RESULTS_NAME="${RESULTS_NAME:-s3-$(date +%Y%m%d-%H%M)}"
PARTS="${PARTS:-lag conflict ryw failover}"   # failover last: it is the only part that moves the primary
REPEATS="${REPEATS:-3}"
BURST_CLIENTS="${BURST_CLIENTS:-2 8 32}"      # lag: pgbench clients of burst.sql
BURST_S="${BURST_S:-45}"; DRAIN_S="${DRAIN_S:-30}"
CONFLICT_VARIANTS="${CONFLICT_VARIANTS:-fb-off-d30 fb-off-d5 fb-on-d30}"   # hot_standby_feedback / streaming delay
SEED_ROWS="${SEED_ROWS:-200000}"              # conflict: rows in s3_burst before the replica query starts
LONG_S="${LONG_S:-40}"                        # conflict: how long the replica query holds its snapshot
RYW_DELAYS="${RYW_DELAYS:-0 5 20 100}"        # ryw: ms between the acknowledged write and the replica read
RYW_S="${RYW_S:-20}"
RYW_BG_CLIENTS="${RYW_BG_CLIENTS:-8}"         # ryw: pgbench clients of the background burst ("burst" variants)
WRITER_RATE="${WRITER_RATE:-200}"             # failover: inserts per second
FAIL_TOTAL_S="${FAIL_TOTAL_S:-60}"; FAIL_AT_S="${FAIL_AT_S:-15}"
CRASH_DETECT_S="${CRASH_DETECT_S:-3}"         # failover crash: seconds between the kill and the promote (a fixed
                                              # "someone noticed" delay; real detection is not part of S3)
GAP="${GAP:-5}"
LOAD_CPUS="${LOAD_CPUS:-3,9,4,10}"            # pgbench and the driver
ADMIN_URL="${ADMIN_URL:-http://localhost:8020}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
DRY_RUN="${DRY_RUN:-0}"

P=ep-postgres; R=ep-postgres-replica; PGB=ep-pgbouncer

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
DRIVER="$HERE/driver.mjs"
FAILOVER="$REPO/scripts/pg-failover.sh"
COMPOSE=(docker compose -f "$REPO/infra/compose/docker-compose.yml")
TEXTFILE="$REPO/infra/compose/textfile/ep_s3_driver.prom"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[s3 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for p in $PARTS; do [[ "$p" =~ ^(lag|conflict|ryw|failover)$ ]] || die "unknown part '$p'"; done

cases() {
  local x
  case $1 in
    lag)      for x in $BURST_CLIENTS; do echo "c$x"; done ;;
    conflict) echo $CONFLICT_VARIANTS | tr ' ' '\n' ;;
    ryw)      for x in $RYW_DELAYS; do echo "raw-d$x-idle"; echo "raw-d$x-burst"; done
              echo api-strong-idle; echo api-eventual-idle; echo api-strong-burst; echo api-eventual-burst ;;
    failover) echo graceful; echo crash ;;
  esac
}
secs_of() {
  case $1 in
    lag) echo $(( BURST_S + DRAIN_S + GAP + 15 )) ;;
    conflict) echo $(( LONG_S + GAP + 45 )) ;;   # + replica recreate when the variant changes, seeding
    ryw) echo $(( RYW_S + GAP + 5 )) ;;
    failover) echo $(( FAIL_TOTAL_S + 150 )) ;;  # + fence check, rewind, failback, rewind
  esac
}

# ---- 3. Plan -----------------------------------------------------------------------------------------------------
n_runs=0; secs=0
for p in $PARTS; do n=$(cases "$p" | wc -l); n_runs=$(( n_runs + n * REPEATS )); secs=$(( secs + n * REPEATS * $(secs_of "$p") )); done
log "S3 plan: core pair $P (primary) / $R (standby) through $PGB; load on cpus $LOAD_CPUS"
for p in $PARTS; do log "  $p: $(cases "$p" | tr '\n' ' ')"; done
log "  $REPEATS repeats, $n_runs runs, about $(( secs / 60 )) min; results $OUT"
[[ " $PARTS " == *" failover "* ]] && log "  failover: $(( 2 * REPEATS )) failovers and as many failbacks of the core database (write outages of about a second each)"
if [ "$DRY_RUN" = 1 ]; then
  for rep in $(seq 1 "$REPEATS"); do for p in $PARTS; do log "  rep $rep $p: $(rotate $((rep - 1)) $(cases "$p"))"; done; done
  log "DRY_RUN=1: nothing was started or measured"
  exit 0
fi

# ---- 4. Helpers --------------------------------------------------------------------------------------------------
set -a; . "$REPO/infra/compose/.env"; . "$REPO/services/admin-api/.env"; set +a
export PGUSER="$POSTGRES_USER" PGPASSWORD="$POSTGRES_PASSWORD"
: "${ADMIN_API_KEY:?ADMIN_API_KEY missing in services/admin-api/.env}"

prom() {
  curl -fsS --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode "query=$1" --data-urlencode "time=$2" 2>/dev/null \
    | jq -r '.data.result[0].value[1] // empty' 2>/dev/null | awk '{ if ($1 == "NaN") print ""; else printf "%.6g", $1 }'
}
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }
ip_of() { docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}' "$1" | awk '{print $1}'; }
# psql inside a node (local socket): no password, no PgBouncer in the way
nq() { docker exec "$1" psql -U "$POSTGRES_USER" -d "${3:-$POSTGRES_DB}" -XAtq -v ON_ERROR_STOP=1 -c "$2"; }
# psql through PgBouncer's transaction pool to the CURRENT primary (what the services see)
bq() { psql -XAtq -h "$(ip_of "$PGB")" -p 6432 -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -c "$1"; }
marker() { docker exec ep-pg-directory psql -U "$POSTGRES_USER" -d directory -Atqc "SELECT node FROM core_primary WHERE cluster = 'core'"; }
lag_bytes() { nq "$P" "SELECT coalesce(max(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)), -1) FROM pg_stat_replication WHERE application_name = 'postgres-replica'"; }
wait_caught_up() {   # wait until the standby replayed everything (max 120 s)
  local b
  for _ in $(seq 1 240); do b=$(lag_bytes 2>/dev/null || echo -1); [ "$b" = 0 ] && return 0; sleep 0.5; done
  log "WARN: replica still $b bytes behind after 120 s"
}
healthy_pair() {
  [ "$(marker)" = postgres ] || return 1
  [ "$(nq "$P" 'SELECT pg_is_in_recovery()' postgres 2>/dev/null)" = f ] || return 1
  [ "$(nq "$R" 'SELECT pg_is_in_recovery()' postgres 2>/dev/null)" = t ] || return 1
  [ "$(nq "$P" "SELECT count(*) FROM pg_stat_replication WHERE application_name = 'postgres-replica' AND state = 'streaming'" postgres)" = 1 ]
}

preflight() {
  for c in docker node psql pgbench jq curl taskset python3 awk; do command -v "$c" >/dev/null || die "'$c' not found"; done
  [ -x "$FAILOVER" ] || die "$FAILOVER missing"
  healthy_pair || die "the core pair is not healthy (postgres primary + postgres-replica streaming): make pg-failover-status; docs/runbooks/failover.md"
  curl -fsS --max-time 3 "$ADMIN_URL/healthz" >/dev/null || die "admin-api not reachable at $ADMIN_URL (make up): it writes the heartbeat and serves the ryw api variants"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null || log "WARN: Prometheus not ready: the Prometheus columns stay empty"
  node -e "require('module').createRequire('$REPO/packages/pg/package.json')('pg')" 2>/dev/null || die "node-postgres missing (pnpm install)"
}

env_snapshot() {
  {
    echo "experiment: $EXP_ID   date: $(date -Is)"
    echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
    echo "kernel: $(uname -r)   node: $(node -v)   pgbench: $(pgbench --version)"
    echo "postgres: $(nq "$P" 'SHOW server_version' postgres); primary $P, standby $R; marker $(marker)"
    for s in synchronous_commit hot_standby_feedback max_standby_streaming_delay wal_keep_size max_wal_senders; do
      echo "  $s: primary=$(nq "$P" "SHOW $s" postgres) standby=$(nq "$R" "SHOW $s" postgres)"
    done
    echo "pgbouncer: $(docker inspect -f '{{.Config.Image}}' "$PGB"); admin-api $ADMIN_URL"
    echo "settings: PARTS=[$PARTS] REPEATS=$REPEATS BURST_CLIENTS=[$BURST_CLIENTS] BURST_S=$BURST_S DRAIN_S=$DRAIN_S"
    echo "          CONFLICT_VARIANTS=[$CONFLICT_VARIANTS] SEED_ROWS=$SEED_ROWS LONG_S=$LONG_S RYW_DELAYS=[$RYW_DELAYS] RYW_S=$RYW_S RYW_BG_CLIENTS=$RYW_BG_CLIENTS"
    echo "          WRITER_RATE=$WRITER_RATE FAIL_TOTAL_S=$FAIL_TOTAL_S FAIL_AT_S=$FAIL_AT_S CRASH_DETECT_S=$CRASH_DETECT_S GAP=$GAP LOAD_CPUS=$LOAD_CPUS"
  } > "$OUT/env.txt"
}

setup_tables() {
  # In the dev database, through PgBouncer (like a service). Dropped at the end.
  bq "CREATE TABLE IF NOT EXISTS s3_burst (id bigserial PRIMARY KEY, grp int NOT NULL, payload text NOT NULL, ts timestamptz NOT NULL DEFAULT now());
      CREATE INDEX IF NOT EXISTS s3_burst_grp ON s3_burst (grp);
      CREATE TABLE IF NOT EXISTS s3_probe (id bigint PRIMARY KEY, ts timestamptz NOT NULL DEFAULT clock_timestamp());" >/dev/null
}

# A tenant on the CORE shard (s1): only the core database has a replica, so only such a tenant's reads can go there.
# Tenants are placed by the ring, so I try s3_t1, s3_t2, ... and keep the first that lands on s1.
setup_tenant() {
  local t h
  h=(-H "Authorization: Bearer $ADMIN_API_KEY" -H 'content-type: application/json')
  for i in $(seq 1 40); do
    t="s3_t$i"
    curl -fsS -X POST "$ADMIN_URL/v1/admin/tenants" "${h[@]}" -d "{\"tenant_id\":\"$t\",\"name\":\"S3 tenant\"}" >/dev/null || die "creating tenant $t failed"
    if [ "$(curl -fsS "$ADMIN_URL/v1/admin/tenants/$t/placement" "${h[@]}" | jq -r .target_shard)" = s1 ]; then S3_TENANT=$t; log "tenant $t is on the core shard s1"; return; fi
  done
  die "no tenant s3_t1..40 landed on shard s1"
}

# background pgbench burst (ryw "burst" variants): started before the driver, stopped after it
BG_PID=""
bg_burst_start() {
  taskset -c "$LOAD_CPUS" pgbench -n -h "$(ip_of "$PGB")" -p 6432 -c "$1" -j 2 -T 3600 -f "$HERE/burst.sql" "$POSTGRES_DB" >"$2" 2>&1 &
  BG_PID=$!
  sleep 3   # let the lag build up before measuring
}
bg_burst_stop() { [ -n "$BG_PID" ] && kill -INT "$BG_PID" 2>/dev/null; wait "$BG_PID" 2>/dev/null || true; BG_PID=""; }

# lag sampler: every 0.5 s the bytes the standby is behind and pg_stat_replication's replay_lag, read on the
# primary directly (exact, independent of Prometheus scrapes). One docker exec + psql per sample.
LAG_PID=""
lag_sampler_start() {
  ( while :; do
      printf '%s\t%s\n' "${EPOCHREALTIME/[.,]/}" \
        "$(nq "$P" "SELECT coalesce(max(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)), -1) || E'\t' || coalesce(max(extract(epoch FROM replay_lag)), 0) FROM pg_stat_replication WHERE application_name = 'postgres-replica'" postgres 2>/dev/null || printf -- '-1\t')"
      sleep 0.5
    done ) >"$1" &
  LAG_PID=$!
}
lag_sampler_stop() { [ -n "$LAG_PID" ] && kill "$LAG_PID" 2>/dev/null; wait "$LAG_PID" 2>/dev/null || true; LAG_PID=""; }

# replica settings (conflict part): recreate ONLY postgres-replica with other values of the two knobs the compose
# file already has (PG_HOT_STANDBY_FEEDBACK, PG_MAX_STANDBY_STREAMING_DELAY). They are command-line settings
# (-c ...), which win over ALTER SYSTEM, so a reload is not enough. The data volume stays; the node-entrypoint
# starts it as a standby again.
CUR_FB=off; CUR_DELAY=30s; CHANGED_REPLICA=0
set_replica_knobs() {   # set_replica_knobs <on|off> <delay>
  [ "$1" = "$CUR_FB" ] && [ "$2" = "$CUR_DELAY" ] && return 0
  log "    recreating $R with hot_standby_feedback=$1 max_standby_streaming_delay=$2"
  PG_HOT_STANDBY_FEEDBACK="$1" PG_MAX_STANDBY_STREAMING_DELAY="$2" "${COMPOSE[@]}" up -d --no-deps --force-recreate postgres-replica >/dev/null
  CUR_FB=$1; CUR_DELAY=$2; CHANGED_REPLICA=1
  for _ in $(seq 1 120); do healthy_pair 2>/dev/null && break; sleep 1; done
  healthy_pair || die "$R did not come back as a streaming standby"
  [ "$(nq "$R" 'SHOW hot_standby_feedback' postgres)" = "$1" ] || die "$R did not take hot_standby_feedback=$1"
}

cleanup() {
  bg_burst_stop; lag_sampler_stop
  rm -f "$TEXTFILE" "$TEXTFILE.tmp"
  if [ "$CHANGED_REPLICA" = 1 ] && [ "$CUR_FB/$CUR_DELAY" != "off/30s" ]; then
    log "putting $R back to the compose defaults (hot_standby_feedback=off, max_standby_streaming_delay=30s)"
    PG_HOT_STANDBY_FEEDBACK=off PG_MAX_STANDBY_STREAMING_DELAY=30s "${COMPOSE[@]}" up -d --no-deps --force-recreate postgres-replica >/dev/null 2>&1 || log "WARN: could not recreate $R"
  fi
  if healthy_pair 2>/dev/null; then bq "DROP TABLE IF EXISTS s3_burst, s3_probe" >/dev/null 2>&1 || true
  else log "WARN: the core pair is not healthy now (marker $(marker 2>/dev/null)): check make pg-failover-status and docs/runbooks/failover.md"; fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM

driver() {   # driver <testid> <part> <variant> <args...>
  local testid=$1 part=$2 variant=$3; shift 3
  PGB_HOST="$(ip_of "$PGB")" PGB_PORT=6432 ADMIN_URL="$ADMIN_URL" S3_TENANT="$S3_TENANT" \
    taskset -c "$LOAD_CPUS" node "$DRIVER" --testid "$testid" --part "$part" --variant "$variant" \
      --textfile "$TEXTFILE" --out "$OUT/runs/$testid.json" "$@" 2>>"$OUT/driver.log"
}
summarize() {   # summarize <part> <json file> <extras...>
  local part=$1 j=$2; shift 2
  [ -s "$j" ] || { log "WARN: no result $j"; return 0; }
  python3 "$ANALYZE" jsonrow --json "$j" "$@" --out "$OUT/summary-$part.tsv" || log "WARN: analyze.py failed for $j"
}
# lag peak (bytes, seconds) and drain time from a sampler file, for samples at/after epoch <from> (µs)
lag_stats() {   # lag_stats <file> <burst start µs> <burst end µs>  ->  "peak_bytes peak_replay_s drain_s"
  awk -F'\t' -v a="$2" -v b="$3" '
    $2 == "" || $2 < 0 { next }
    $1 >= a && $2 > pb { pb = $2 } $1 >= a && $3 > ps { ps = $3 }
    $1 >= b && !done && $2 < 1048576 { drain = ($1 - b) / 1e6; done = 1 }
    END { printf "%d %.2f %s", pb, ps, done ? sprintf("%.1f", drain) : "never" }' "$1"
}

# ---- 5. Parts ----------------------------------------------------------------------------------------------------
run_lag() {   # run_lag <variant cN> <rep>
  local v=$1 rep=$2 c=${1#c} testid="s3-lag-$1-n$2" dir t0 t1 a b st=ok stats
  dir="$OUT/runs/$testid"; mkdir -p "$dir"; log "  $testid  (burst ${BURST_S}s with $c clients, then ${DRAIN_S}s drain)"
  bq "TRUNCATE s3_burst" >/dev/null; nq "$P" "CHECKPOINT" >/dev/null; wait_caught_up; sleep "$GAP"
  lag_sampler_start "$dir/lag.tsv"
  local lsn0 lsn1
  lsn0=$(nq "$P" "SELECT pg_current_wal_lsn()" postgres)
  t0=$(date +%s); a=${EPOCHREALTIME/[.,]/}
  taskset -c "$LOAD_CPUS" pgbench -n -h "$(ip_of "$PGB")" -p 6432 -c "$c" -j "$(( c < 4 ? c : 4 ))" -T "$BURST_S" -P 5 \
    -f "$HERE/burst.sql" "$POSTGRES_DB" >"$dir/pgbench.out" 2>&1 || st=FAILED
  b=${EPOCHREALTIME/[.,]/}
  lsn1=$(nq "$P" "SELECT pg_current_wal_lsn()" postgres)
  sleep "$DRAIN_S"; lag_sampler_stop; t1=$(date +%s)
  record "$testid" lag "$t0" "$t1" "$st"
  read -r pb ps drain <<<"$(lag_stats "$dir/lag.tsv" "$a" "$b")"
  jq -nc --arg t "$testid" --arg v "$v" --argjson c "$c" --arg tps "$(awk -F'= ' '/^tps/ {printf "%.0f", $2}' "$dir/pgbench.out")" \
    --arg pb "$pb" --arg ps "$ps" --arg dr "$drain" \
    --arg wal "$(nq "$P" "SELECT round((pg_wal_lsn_diff('$lsn1', '$lsn0') / 1048576.0 / $BURST_S)::numeric, 1)" postgres)" \
    --arg hb "$(prom "max_over_time(ep:pg_replica_lag_seconds[$(( t1 - t0 ))s])" "$t1")" \
    --arg app "$(prom "max_over_time(max(ep_pg_replica_observed_lag_seconds)[$(( t1 - t0 ))s:1s])" "$t1")" \
    --arg route "$(prom "sum(increase(ep_pg_read_route_total{target=\"primary\",reason=\"lag\"}[$(( t1 - t0 ))s]))" "$t1")" \
    '{testid:$t, phase:"lag", variant:$v, clients:$c, tps:$tps, rows_per_s:(($tps|tonumber? // 0)*50), peak_lag_bytes:$pb,
      peak_lag_mb:(($pb|tonumber)/1048576*10|round/10), peak_replay_lag_s:$ps, drain_s:$dr, wal_mb_per_s:$wal,
      heartbeat_lag_max_s:$hb, app_probe_lag_max_s:$app, reads_sent_to_primary_lag:$route,
      verdict:(if $dr == "never" then "NOT_DRAINED" else "OK" end)}' >"$OUT/runs/$testid.json"
  summarize lag "$OUT/runs/$testid.json"
}

run_conflict() {   # run_conflict <fb-off-d30|...> <rep>
  local v=$1 rep=$2 testid="s3-conflict-$1-n$2" dir fb delay t0 t1 c0 c1 qs qe qrc st=ok a b
  dir="$OUT/runs/$testid"; mkdir -p "$dir"
  fb=$(cut -d- -f2 <<<"$v"); delay="$(cut -d- -f3 <<<"$v" | tr -d d)s"
  log "  $testid  (hot_standby_feedback=$fb, max_standby_streaming_delay=$delay; replica query ${LONG_S}s)"
  set_replica_knobs "$fb" "$delay"
  bq "TRUNCATE s3_burst" >/dev/null
  bq "INSERT INTO s3_burst (grp, payload) SELECT g % 1000, repeat(md5(g::text), 4) FROM generate_series(1, $SEED_ROWS) g" >/dev/null
  nq "$P" "VACUUM ANALYZE s3_burst" >/dev/null; nq "$P" "CHECKPOINT" >/dev/null   # separate -c: VACUUM refuses a transaction block
  wait_caught_up; sleep "$GAP"
  c0=$(nq "$R" "SELECT confl_snapshot FROM pg_stat_database_conflicts WHERE datname = current_database()")
  lag_sampler_start "$dir/lag.tsv"
  t0=$(date +%s); a=${EPOCHREALTIME/[.,]/}
  # the long reader on the REPLICA: one snapshot (REPEATABLE READ) held for LONG_S seconds, reading the table at
  # the start and again at the end. Directly in the container, not through PgBouncer (its query_timeout is 30 s).
  ( qs=${EPOCHREALTIME/[.,]/}
    docker exec "$R" psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -XAtq -v ON_ERROR_STOP=1 \
      -c "BEGIN ISOLATION LEVEL REPEATABLE READ" -c "SELECT count(*) FROM s3_burst" -c "SELECT pg_sleep($LONG_S)" \
      -c "SELECT count(*) FROM s3_burst" -c "COMMIT" >"$dir/replica-query.out" 2>&1
    printf '%s %s %s\n' "$?" "$qs" "${EPOCHREALTIME/[.,]/}" >"$dir/replica-query.rc" ) &
  local qpid=$!
  sleep 3
  # on the PRIMARY: make a quarter of the rows dead, then VACUUM them away. VERBOSE prints how many dead rows it
  # could remove and how many it had to keep ("dead but not yet removable") because some snapshot still needs them.
  b=${EPOCHREALTIME/[.,]/}
  nq "$P" "UPDATE s3_burst SET payload = md5(payload) WHERE id % 4 = 0" >/dev/null
  docker exec "$P" psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -XAtq -c "VACUUM (VERBOSE) s3_burst" >"$dir/vacuum.out" 2>&1 || true
  wait "$qpid" || true
  sleep 5; lag_sampler_stop; t1=$(date +%s)
  record "$testid" conflict "$t0" "$t1" "$st"
  c1=$(nq "$R" "SELECT confl_snapshot FROM pg_stat_database_conflicts WHERE datname = current_database()")
  read -r qrc qs qe <"$dir/replica-query.rc"
  read -r pb ps _ <<<"$(lag_stats "$dir/lag.tsv" "$b" "$b")"
  local removed kept outcome
  removed=$(grep -oE 'tuples: [0-9]+ removed' "$dir/vacuum.out" | head -1 | grep -oE '[0-9]+' || true)
  kept=$(grep -oE '[0-9]+ are dead but not yet removable' "$dir/vacuum.out" | head -1 | grep -oE '^[0-9]+' || true)
  outcome=completed; [ "$qrc" != 0 ] && { grep -q 'conflict with recovery' "$dir/replica-query.out" && outcome=cancelled_conflict || outcome=failed; }
  jq -nc --arg t "$testid" --arg v "$v" --arg fb "$fb" --arg d "$delay" --arg o "$outcome" \
    --arg qd "$(awk -v s="$qs" -v e="$qe" 'BEGIN {printf "%.1f", (e - s) / 1e6}')" \
    --arg cancel_after "$( [ "$outcome" = cancelled_conflict ] && awk -v s="$b" -v e="$qe" 'BEGIN {printf "%.1f", (e - s) / 1e6}' || true)" \
    --arg cf "$(( ${c1:-0} - ${c0:-0} ))" --arg pb "$pb" --arg ps "$ps" --arg rm "${removed:-}" --arg kp "${kept:-}" \
    --arg dead "$(nq "$P" "SELECT n_dead_tup FROM pg_stat_user_tables WHERE relname = 's3_burst'")" \
    '{testid:$t, phase:"conflict", variant:$v, feedback:$fb, max_standby_delay:$d, replica_query:$o, query_s:$qd,
      cancelled_after_vacuum_s:$cancel_after, snapshot_conflicts:$cf, peak_lag_mb:(($pb|tonumber)/1048576*10|round/10),
      peak_replay_lag_s:$ps, vacuum_removed:$rm, vacuum_kept_dead:$kp, n_dead_tup_after:$dead,
      verdict:$o}' >"$OUT/runs/$testid.json"
  summarize conflict "$OUT/runs/$testid.json"
}

run_ryw() {   # run_ryw <raw-dN-idle|raw-dN-burst|api-strong-idle|...> <rep>
  local v=$1 rep=$2 testid="s3-ryw-$1-n$2" t0 t1 st=ok load kind
  load=${v##*-}; kind=${v%-*}
  log "  $testid"
  bq "TRUNCATE s3_probe" >/dev/null; wait_caught_up; sleep "$GAP"
  [ "$load" = burst ] && bg_burst_start "$RYW_BG_CLIENTS" "$OUT/runs/$testid.bg.out"
  t0=$(date +%s)
  case $kind in
    raw-d*) driver "$testid" ryw "$v" --mode ryw-raw --delay-ms "${kind#raw-d}" --duration "$RYW_S" || st=FAILED ;;
    api-*)  driver "$testid" ryw "$v" --mode ryw-api --consistency "${kind#api-}" --duration "$RYW_S" || st=FAILED ;;
  esac
  t1=$(date +%s)
  bg_burst_stop
  record "$testid" ryw "$t0" "$t1" "$st"
  sleep 2
  # api and raw rows have different columns: two summaries
  local part=ryw-raw; [[ "$kind" == api-* ]] && part=ryw-api
  summarize "$part" "$OUT/runs/$testid.json" --extra "load=$load" \
    --extra "lag_max_s=$(prom "max_over_time(ep:pg_replica_lag_seconds[$(( t1 - t0 ))s])" "$t1")" \
    --extra "lag_max_mb=$(prom "max_over_time(ep:pg_replica_lag_bytes[$(( t1 - t0 ))s]) / 2^20" "$t1")"
}

run_failover() {   # run_failover <graceful|crash> <rep>
  local v=$1 rep=$2 testid="s3-failover-$1-n$2" dir t0 t1 st=ok wpid fenced answers rew t_rb t_fb
  dir="$OUT/runs/$testid"; mkdir -p "$dir"
  healthy_pair || die "core pair not healthy before $testid (make pg-failover-status)"
  log "  $testid  (writer ${WRITER_RATE}/s for ${FAIL_TOTAL_S}s, failure at ${FAIL_AT_S}s)"
  bq "TRUNCATE s3_probe" >/dev/null; wait_caught_up; sleep "$GAP"
  t0=$(date +%s)
  driver "$testid" failover "$v" --mode writer --rate "$WRITER_RATE" --duration "$FAIL_TOTAL_S" &
  wpid=$!
  sleep "$FAIL_AT_S"
  if [ "$v" = crash ]; then
    log "    docker kill $P (no clean shutdown: WAL it did not send yet is lost), promote after ${CRASH_DETECT_S}s"
    docker kill "$P" >/dev/null
    sleep "$CRASH_DETECT_S"
  fi
  "$FAILOVER" promote >"$dir/promote.log" 2>&1 || { st=FAILED; log "    WARN: promote failed (see $dir/promote.log)"; }
  wait "$wpid" || st=FAILED
  t1=$(date +%s)
  record "$testid" failover "$t0" "$t1" "$st"

  # the returning old primary must refuse to serve (FENCED in its log, no Postgres answering)
  docker start "$P" >/dev/null 2>&1 || true
  sleep 8
  docker logs --tail 30 "$P" 2>&1 | grep -q FENCED && fenced=yes || fenced=no
  answers=no; nq "$P" 'SELECT 1' postgres >/dev/null 2>&1 && answers=yes
  # rejoin it (pg_rewind) and fail back so postgres is the primary again for the next run
  t_rb=${EPOCHREALTIME/[.,]/}
  "$FAILOVER" rebuild-replica >"$dir/rebuild.log" 2>&1 || die "rebuild-replica failed after $testid: see $dir/rebuild.log and docs/runbooks/failover.md"
  t_rb=$(( (${EPOCHREALTIME/[.,]/} - t_rb) / 1000 ))
  rew=$(grep -oE 'servers diverged at WAL location [0-9A-F/]+ on timeline [0-9]+|no rewind required|not shut down cleanly' "$dir/rebuild.log" | head -1 || true)
  t_fb=${EPOCHREALTIME/[.,]/}
  "$FAILOVER" promote >"$dir/failback.log" 2>&1 && "$FAILOVER" rebuild-replica >>"$dir/failback.log" 2>&1 \
    || die "failback failed after $testid: see $dir/failback.log and docs/runbooks/failover.md"
  t_fb=$(( (${EPOCHREALTIME/[.,]/} - t_fb) / 1000 ))
  healthy_pair || die "core pair not healthy after the failback of $testid"
  local outage_script; outage_script=$(grep -oE 'write outage[^:]*: [0-9]+ ms' "$dir/promote.log" | grep -oE '[0-9]+ ms' | tr -d ' ms' || true)
  summarize failover "$OUT/runs/$testid.json" --extra "script_outage_ms=$outage_script" --extra "old_primary_fenced=$fenced" \
    --extra "old_primary_answers=$answers" --extra "rewind=${rew:-unknown}" --extra "rebuild_ms=$t_rb" --extra "failback_ms=$t_fb"
}

# ---- 6. Main -----------------------------------------------------------------------------------------------------
preflight
mkdir -p "$OUT/runs"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
env_snapshot
setup_tables
S3_TENANT=""; [[ " $PARTS " == *" ryw "* ]] && setup_tenant
for rep in $(seq 1 "$REPEATS"); do
  for p in $PARTS; do
    for c in $(rotate $((rep - 1)) $(cases "$p")); do "run_$p" "$c" "$rep"; done
  done
done

for f in "$OUT"/summary-*.tsv; do [ -s "$f" ] && { echo; log "$(basename "$f")"; python3 "$ANALYZE" table --all "$f"; }; done
log "done. Zoom Grafana to the windows in $RUNS_TSV."
