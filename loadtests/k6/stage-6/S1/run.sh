#!/usr/bin/env bash
# S1 Connection storm: direct vs PgBouncer. pgbench opens N client connections (50, 200, 1000) to the experiment's own
# Postgres (pg-s1), either directly or through PgBouncer in transaction mode (pgbouncer-s1), and every connection runs
# the same small ingest-like INSERT as fast as it can. Then a pool-size sweep behind PgBouncer at 1000 clients, and a
# "churn" part where every transaction opens a new connection (pgbench -C).
# Measured: throughput, latency p50/p95/p99, connection time, Postgres CPU, context switches and memory, PgBouncer's
# waiting clients and wait time, and what the active backends wait on.
#
# Why pgbench and not k6: the variable is the number of DATABASE connections. k6 cannot speak the Postgres protocol,
# and going through ingest-api would put Node's single thread and its own pool in front of the thing I want to see.
# pgbench is Postgres' own load tool: -c N holds N connections, each running the script in a closed loop.
#
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh                                             print the plan, start nothing
#         PARTS=matrix CLIENTS=200 REPEATS=1 RESULTS_NAME=s1-trial ./run.sh   plumbing trial (2 runs, ~3 min)
#         ./run.sh                                                       the full experiment (~45 min)
#         KEEP_STACK=1 ./run.sh                                          leave pg-s1 / pgbouncer-s1 running afterwards
set -euo pipefail

# ---- 1. Settings (every one can be overridden from the environment) ---------------------------------------------
EXP_ID="S1"
RESULTS_NAME="${RESULTS_NAME:-s1-$(date +%Y%m%d-%H%M)}"
PARTS="${PARTS:-matrix pool churn}"     # which parts to run, in this order inside every repeat
MODES="${MODES:-direct pgbouncer}"      # matrix + churn: how pgbench reaches Postgres
CLIENTS="${CLIENTS:-50 200 1000}"       # matrix: pgbench client connections
MATRIX_POOL="${MATRIX_POOL:-20}"        # matrix + churn: PgBouncer pool size (the PRD sketch's default_pool_size)
POOLS="${POOLS:-5 10 40 100}"           # pool part: pool sizes (20 comes from the matrix at 1000 clients)
POOL_CLIENTS="${POOL_CLIENTS:-1000}"    # pool part: clients
CHURN_CLIENTS="${CHURN_CLIENTS:-200}"   # churn part: clients, each reconnecting for every transaction (-C)
REPEATS="${REPEATS:-3}"
DURATION="${DURATION:-60}"              # seconds of pgbench per run (matrix, pool)
CHURN_DURATION="${CHURN_DURATION:-30}"  # seconds per churn run (forking a backend per transaction is slow)
WARM_S="${WARM_S:-10}"                  # first seconds of every run left out of every number
GAP="${GAP:-5}"                         # seconds between the reset and pgbench (PgBouncer up, checkpoint done)
WORKLOAD="${WORKLOAD:-write}"           # write = ingest-like INSERT (write.sql); read = primary-key SELECT (read.sql)
PGBENCH_CPUS="${PGBENCH_CPUS:-3,9,4,10}"   # cores 3 and 4: not Postgres (1,7,2,8), not PgBouncer (0,6), not monitoring (5,11)
PGBENCH_THREADS="${PGBENCH_THREADS:-4}" # pgbench -j: one thread per pinned cpu
SAMPLING_RATE="${SAMPLING_RATE:-0.1}"   # share of transactions written to the per-transaction log (for percentiles)
KEEP_STACK="${KEEP_STACK:-0}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
DRY_RUN="${DRY_RUN:-0}"

PG_CONTAINER=ep-pg-s1
PGB_CONTAINER=ep-pgbouncer-s1
DB=s1

# ---- 2. Paths ------------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
COMPOSE=(docker compose -f "$REPO/infra/compose/docker-compose.yml" --profile s1)
TEXTFILE_DIR="$REPO/infra/compose/textfile"
LIVE_PROM="$TEXTFILE_DIR/ep_s1_pgbench.prom"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY_TSV="$OUT/summary.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[s1 %(%H:%M:%S)T] %s\n' -1 "$*"; }
# rotate <n> <items...>: the items starting at position n, so every repeat runs the cases in another order and slow
# drift (a warmer disk, a fuller page cache) does not always hit the same case.
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for p in $PARTS; do [[ "$p" =~ ^(matrix|pool|churn)$ ]] || die "unknown part '$p'"; done
for m in $MODES; do [[ "$m" =~ ^(direct|pgbouncer)$ ]] || die "unknown mode '$m'"; done
[[ "$WORKLOAD" =~ ^(write|read)$ ]] || die "WORKLOAD must be write or read"

# cases <part>: one "mode:clients:pool:churn" word per case of that part
cases() {
  local m c p
  case $1 in
    matrix) for c in $CLIENTS; do for m in $MODES; do echo "$m:$c:$MATRIX_POOL:0"; done; done ;;   # modes alternate
    pool)   for p in $POOLS; do echo "pgbouncer:$POOL_CLIENTS:$p:0"; done ;;
    churn)  for m in $MODES; do echo "$m:$CHURN_CLIENTS:$MATRIX_POOL:1"; done ;;
  esac
}

# ---- 3. Plan -------------------------------------------------------------------------------------------------------
n_runs=0; secs=0
for p in $PARTS; do
  n=$(cases "$p" | wc -l); d=$DURATION; [ "$p" = churn ] && d=$CHURN_DURATION
  n_runs=$(( n_runs + n * REPEATS )); secs=$(( secs + n * REPEATS * (d + GAP + 20) ))   # +20: reset, restart, read-out
done
log "S1 plan: workload $WORKLOAD on $PG_CONTAINER (direct) or $PGB_CONTAINER (transaction pooling); pgbench on cpus $PGBENCH_CPUS, -j $PGBENCH_THREADS"
log "  parts [$PARTS], $REPEATS repeats, ${DURATION}s per run (churn ${CHURN_DURATION}s), first ${WARM_S}s dropped"
for p in $PARTS; do log "  $p: $(cases "$p" | tr '\n' ' ')"; done
log "  $n_runs runs, about $(( secs / 60 )) min; results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  for rep in $(seq 1 "$REPEATS"); do
    for p in $PARTS; do log "  rep $rep $p: $(rotate $((rep - 1)) $(cases "$p"))"; done
  done
  log "DRY_RUN=1: nothing was started or measured"
  exit 0
fi

# ---- 4. Helpers ----------------------------------------------------------------------------------------------------
# Credentials of the dev stack (POSTGRES_USER / POSTGRES_PASSWORD). PGPASSWORD is read by pgbench and psql, so the
# password never appears on a command line (ps would show it).
set -a; . "$REPO/infra/compose/.env"; set +a
export PGUSER="$POSTGRES_USER" PGPASSWORD="$POSTGRES_PASSWORD"

prom() {   # prom <query> <epoch>: one number from Prometheus, "" if there is none
  curl -fsS --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode "query=$1" --data-urlencode "time=$2" 2>/dev/null \
    | jq -r '.data.result[0].value[1] // empty' 2>/dev/null | awk '{ if ($1 == "NaN") print ""; else printf "%.6g", $1 }'
}
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }
ip_of() { docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}' "$1" | awk '{print $1}'; }
# psql straight to pg-s1 (its container IP, see run_pgbench for why not localhost)
pg() { psql -XAtq -h "$(ip_of "$PG_CONTAINER")" -p 5432 -d "$DB" -v ON_ERROR_STOP=1 "$@"; }
wait_healthy() {   # wait_healthy <container>
  local s
  for _ in $(seq 1 60); do
    s=$(docker inspect -f '{{.State.Health.Status}}' "$1" 2>/dev/null || true)
    [ "$s" = healthy ] && return 0
    sleep 1
  done
  die "$1 did not become healthy (docker logs $1)"
}

preflight() {
  for c in docker pgbench psql jq curl taskset python3 awk gzip; do command -v "$c" >/dev/null || die "'$c' not found"; done
  [ -f "$REPO/infra/compose/.env" ] || die "infra/compose/.env missing"
  [ -d "$TEXTFILE_DIR" ] || die "$TEXTFILE_DIR missing"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null \
    || log "WARN: Prometheus not ready at $PROM_URL: the Prometheus columns stay empty (start it: see README section 1)"
  curl -fsS --max-time 3 localhost:9100/metrics >/dev/null \
    || log "WARN: node_exporter not reachable on :9100: no CPU, context-switch or textfile metrics"
  # The runtime stack's Postgres and Redis containers share cpus 1,7,2,8 with pg-s1. Idle they cost little, busy
  # they steal CPU from the thing being measured. I only warn: stopping them is my decision, not the script's.
  local busy
  busy=$(docker ps --format '{{.Names}}' | grep -E '^ep-(postgres|postgres-replica|pg-directory|pg-shard-[0-9]|redis.*|pgbouncer)$' | tr '\n' ' ' || true)
  [ -z "$busy" ] || log "WARN: running on pg-s1's cpus: $busy(stop them for clean numbers, README section 1)"
  # 1000 client sockets + log files: more than the usual soft limit of 1024 open files. Raising the SOFT limit up to
  # the hard limit needs no root and only affects this script and pgbench.
  local hard; hard=$(ulimit -Hn); [ "$hard" = unlimited ] && hard=65536
  ulimit -Sn "$(( hard < 8192 ? hard : 8192 ))"
  [ "$(ulimit -Sn)" -ge 2100 ] || die "open-files limit $(ulimit -Sn) is too low for 1000 clients (hard limit $hard)"
}

env_snapshot() {
  {
    echo "experiment: $EXP_ID   date: $(date -Is)"
    echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
    echo "kernel: $(uname -r)   cpus: $(nproc)   pgbench: $(pgbench --version)   ulimit -n: $(ulimit -Sn)"
    echo "postgres: $(pg -c 'SHOW server_version') max_connections=$(pg -c 'SHOW max_connections') shared_buffers=$(pg -c 'SHOW shared_buffers') synchronous_commit=$(pg -c 'SHOW synchronous_commit')"
    echo "pg-s1: cpuset $(docker inspect -f '{{.HostConfig.CpusetCpus}}' "$PG_CONTAINER") cpus $(docker inspect -f '{{.HostConfig.NanoCpus}}' "$PG_CONTAINER" | awk '{print $1/1e9}') mem $(docker inspect -f '{{.HostConfig.Memory}}' "$PG_CONTAINER" | awk '{printf "%.1f GB", $1/2^30}')"
    echo "pgbouncer-s1: $(docker inspect -f '{{.Config.Image}}' "$PGB_CONTAINER") cpuset $(docker inspect -f '{{.HostConfig.CpusetCpus}}' "$PGB_CONTAINER") cpus 1"
    echo "pgbench: cpus $PGBENCH_CPUS -j $PGBENCH_THREADS sampling $SAMPLING_RATE workload $WORKLOAD"
    echo "settings: PARTS=[$PARTS] MODES=[$MODES] CLIENTS=[$CLIENTS] MATRIX_POOL=$MATRIX_POOL POOLS=[$POOLS] POOL_CLIENTS=$POOL_CLIENTS"
    echo "          CHURN_CLIENTS=$CHURN_CLIENTS REPEATS=$REPEATS DURATION=$DURATION CHURN_DURATION=$CHURN_DURATION WARM_S=$WARM_S GAP=$GAP"
    echo "sysctl: kernel.sched_autogroup_enabled=$(cat /proc/sys/kernel/sched_autogroup_enabled 2>/dev/null) net.core.somaxconn=$(cat /proc/sys/net/core/somaxconn) kernel.threads-max=$(cat /proc/sys/kernel/threads-max)"
  } > "$OUT/env.txt"
}

# ---- Exporters: started here, stopped by the EXIT trap -------------------------------------------------------------
PG_EXP_PID=""; PGB_EXP_PID=""; ACT_EXP_PID=""
start_pg_exporters() {
  # Postgres container: CPU, memory (also anon = private memory of the backends), context switches summed over every
  # process in the container (pg-container-exporter.sh, options added by S1).
  PG_CONTAINER="$PG_CONTAINER" OUT_NAME=ep_pg_container_s1.prom LABEL_CONTAINER=1 CTX_SWITCHES=1 MEMORY_ANON=1 \
    TEXTFILE_DIR="$TEXTFILE_DIR" "$REPO/infra/scripts/pg-container-exporter.sh" 2>>"$OUT/exporters.log" &
  PG_EXP_PID=$!
  # what the backends are doing (pg-activity-exporter.sh, added by S1): one psql connection per second, direct
  PGHOST="$(ip_of "$PG_CONTAINER")" PGPORT=5432 PGDATABASE="$DB" OUT_NAME=ep_pg_activity_s1.prom \
    TEXTFILE_DIR="$TEXTFILE_DIR" "$REPO/infra/scripts/pg-activity-exporter.sh" 2>>"$OUT/exporters.log" &
  ACT_EXP_PID=$!
}
start_pgb_exporter() {   # again after every PgBouncer restart: a new container is a new cgroup
  [ -n "$PGB_EXP_PID" ] && kill "$PGB_EXP_PID" 2>/dev/null && wait "$PGB_EXP_PID" 2>/dev/null || true
  PG_CONTAINER="$PGB_CONTAINER" OUT_NAME=ep_pg_container_pgbouncer_s1.prom LABEL_CONTAINER=1 \
    TEXTFILE_DIR="$TEXTFILE_DIR" "$REPO/infra/scripts/pg-container-exporter.sh" 2>>"$OUT/exporters.log" &
  PGB_EXP_PID=$!
}

cleanup() {
  local p
  for p in $PG_EXP_PID $PGB_EXP_PID $ACT_EXP_PID; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -f "$LIVE_PROM" "$LIVE_PROM.tmp"
  if [ "$KEEP_STACK" != 1 ]; then
    log "stopping pg-s1, pgbouncer-s1 and its exporter (KEEP_STACK=1 keeps them; the data volume is kept either way)"
    "${COMPOSE[@]}" stop pgbouncer-exporter-s1 pgbouncer-s1 pg-s1 >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM

start_stack() {
  log "starting $PG_CONTAINER (profile s1)"
  # --no-deps: only the S1 containers, never the runtime stack they share a project with
  "${COMPOSE[@]}" up -d --no-deps pg-s1 >/dev/null
  wait_healthy "$PG_CONTAINER"
  restart_pgbouncer "$MATRIX_POOL"
  "${COMPOSE[@]}" up -d --no-deps pgbouncer-exporter-s1 >/dev/null
}

# restart_pgbouncer <pool>: a NEW PgBouncer container with this pool size. Before every run, also direct ones: a fresh
# PgBouncer holds no server connections (min_pool_size = 0), so an earlier run's idle server connections never
# sit in pg-s1 during the next run, and SHOW STATS starts from zero.
restart_pgbouncer() {
  S1_POOL_SIZE="$1" "${COMPOSE[@]}" up -d --no-deps --force-recreate pgbouncer-s1 >/dev/null
  wait_healthy "$PGB_CONTAINER"
  start_pgb_exporter
}

setup_schema() {
  # s1_events: the shape of the ingest events table (tenant + event id primary key, timestamp, JSON payload).
  # s1_tenants: 10,000 rows for the read workload, small enough to stay in shared_buffers.
  pg <<'SQL'
CREATE TABLE IF NOT EXISTS s1_events (
  tenant_id int         NOT NULL,
  event_id  text        NOT NULL,
  ts        timestamptz NOT NULL DEFAULT now(),
  payload   jsonb       NOT NULL,
  PRIMARY KEY (tenant_id, event_id)
);
CREATE TABLE IF NOT EXISTS s1_tenants (id int PRIMARY KEY, name text NOT NULL, rate_per_s int NOT NULL, burst int NOT NULL);
INSERT INTO s1_tenants SELECT g, 'tenant-' || g, 1000, 2000 FROM generate_series(1, 10000) g ON CONFLICT DO NOTHING;
ANALYZE s1_tenants;
SQL
}

# reset before every run: empty table (every run inserts into the same small, fresh index) and a checkpoint, so a
# checkpoint triggered by the previous run's WAL does not land inside this run.
reset_db() { pg -c "TRUNCATE s1_events" -c "CHECKPOINT" >/dev/null; }

# live_textfile <labels>: turns pgbench's "progress: 12.0 s, 4567.8 tps, lat 2.190 ms stddev 1.234, 0 failed" lines
# into ep_s1_pgbench_* gauges for Grafana (pgbench has no metrics endpoint). Everything else passes through.
live_textfile() {
  local labels=$1 line
  while IFS= read -r line; do
    printf '%s\n' "$line"
    if [[ "$line" =~ ^progress:\ ([0-9.]+)\ s,\ ([0-9.]+)\ tps,\ lat\ ([0-9.]+)\ ms\ stddev\ ([0-9.naNA]+)(,\ ([0-9]+)\ failed)? ]]; then
      {
        echo "# TYPE ep_s1_pgbench_tps gauge"
        echo "ep_s1_pgbench_tps{$labels} ${BASH_REMATCH[2]}"
        echo "# TYPE ep_s1_pgbench_latency_avg_ms gauge"
        echo "ep_s1_pgbench_latency_avg_ms{$labels} ${BASH_REMATCH[3]}"
        echo "# TYPE ep_s1_pgbench_failed gauge"
        echo "ep_s1_pgbench_failed{$labels} ${BASH_REMATCH[6]:-0}"
      } > "$LIVE_PROM.tmp" && mv "$LIVE_PROM.tmp" "$LIVE_PROM"
    fi
  done
}

# run_pgbench <mode> <clients> <churn> <run dir> <labels> <duration>
run_pgbench() {
  local mode=$1 c=$2 churn=$3 dir=$4 labels=$5 d=$6 host port extra=()
  # Connect to the container IPs, not to localhost:5437 / :6433. A published port on localhost goes through
  # docker-proxy, a userland process that copies every byte; with 1000 connections it would be a third program in
  # the path, costing CPU outside both containers. The bridge IPs are reachable from the host directly.
  if [ "$mode" = direct ]; then host=$(ip_of "$PG_CONTAINER"); port=5432; else host=$(ip_of "$PGB_CONTAINER"); port=6432; fi
  [ "$churn" = 1 ] && extra+=(-C)   # -C: a new connection for every transaction (connect, auth, one INSERT, close)
  # (the database name is the last, positional argument: in pgbench -d means --debug, not the database)
  # -n            no VACUUM of pgbench's own tables first (we do not use them)
  # -c / -j       client connections / pgbench threads (each thread drives c/j connections with poll())
  # -T            seconds; -P 1 one progress line per second (stderr); -f the transaction script
  # --log ...     per-transaction latency, for a SAMPLE of transactions (percentiles are computed from it)
  taskset -c "$PGBENCH_CPUS" pgbench -n -h "$host" -p "$port" -c "$c" -j "$PGBENCH_THREADS" -T "$d" -P 1 \
    -f "$HERE/$WORKLOAD.sql" --log --log-prefix="$dir/txlog" --sampling-rate="$SAMPLING_RATE" "${extra[@]}" "$DB" 2>&1 \
    | live_textfile "$labels" > "$dir/pgbench.out"
  local rc=${PIPESTATUS[0]}
  rm -f "$LIVE_PROM"   # Grafana shows a gap between runs instead of the last value
  return "$rc"
}

# ---- 5. One run ----------------------------------------------------------------------------------------------------
EXTRAS=()
collect_after_run() {   # collect_after_run <mode> <steady start epoch> <end epoch> <run dir>
  local mode=$1 a=$2 b=$3 dir=$4 w pgc pgb tps
  w="$(( b - a ))s"
  pgc="container=\"$PG_CONTAINER\""; pgb="container=\"$PGB_CONTAINER\""
  # cheap end-of-run snapshots (one query each), kept as captures
  { echo "=== S1 $(basename "$dir") SHOW POOLS at $(date -Is)"
    PGPASSWORD="$POSTGRES_PASSWORD" psql -XAt -F $'\t' -h "$(ip_of "$PGB_CONTAINER")" -p 6432 -d pgbouncer -c 'SHOW POOLS' 2>&1 || true
  } > "$dir/show-pools.txt"
  # one number per signal for the steady window [a, b], each with its query (the dashboard shows the time series)
  EXTRAS=(
    --extra "pg_cpu=$(prom "sum(increase(ep_pg_container_cpu_seconds_total{$pgc}[$w]))/$(( b - a ))" "$b")"
    --extra "pg_sys_share=$(prom "sum(increase(ep_pg_container_cpu_seconds_total{$pgc,mode=\"system\"}[$w])) / sum(increase(ep_pg_container_cpu_seconds_total{$pgc}[$w]))" "$b")"
    --extra "pg_throttled_s=$(prom "increase(ep_pg_container_cpu_throttled_seconds_total{$pgc}[$w])" "$b")"
    --extra "ctxsw_s=$(prom "sum(rate(ep_pg_container_ctx_switches_total{$pgc}[$w]))" "$b")"
    --extra "invol_s=$(prom "rate(ep_pg_container_ctx_switches_total{$pgc,kind=\"involuntary\"}[$w])" "$b")"
    --extra "pg_procs=$(prom "max_over_time(ep_pg_container_processes{$pgc}[$w])" "$b")"
    --extra "pg_anon_mb=$(prom "max_over_time(ep_pg_container_memory_anon_bytes{$pgc}[$w]) / 2^20" "$b")"
    --extra "active_avg=$(prom "avg_over_time(ep_pg_activity_backends{db=\"$DB\",state=\"active\"}[$w])" "$b")"
    --extra "on_cpu_avg=$(prom "avg_over_time(ep_pg_activity_active_waits{db=\"$DB\",wait_type=\"CPU\"}[$w])" "$b")"
    --extra "top_wait=$(curl -fsS --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode "time=$b" \
        --data-urlencode "query=topk(1, avg_over_time(ep_pg_activity_active_waits{db=\"$DB\",wait_type!=\"CPU\"}[$w]))" 2>/dev/null \
        | jq -r '.data.result[0] // empty | "\(.metric.wait_type):\(.metric.wait_event)=\(.value[1] | tonumber | . * 10 | round / 10)"' 2>/dev/null || true)"
    --extra "pgb_cpu=$(prom "sum(increase(ep_pg_container_cpu_seconds_total{$pgb}[$w]))/$(( b - a ))" "$b")"
    --extra "cl_wait_max=$(prom "max_over_time(sum(pgbouncer_pools_client_waiting_connections{job=\"pgbouncer-s1\",database=\"$DB\"})[$w:2s])" "$b")"
    --extra "maxwait_ms=$(prom "max_over_time(max(pgbouncer_pools_client_maxwait_seconds{job=\"pgbouncer-s1\",database=\"$DB\"})[$w:2s]) * 1000" "$b")"
    --extra "sv_active_max=$(prom "max_over_time(sum(pgbouncer_pools_server_active_connections{job=\"pgbouncer-s1\",database=\"$DB\"})[$w:2s])" "$b")"
  )
  # in direct mode PgBouncer is idle: its columns would only say "0", so leave them empty
  if [ "$mode" = direct ]; then
    local i; for i in "${!EXTRAS[@]}"; do [[ "${EXTRAS[$i]}" =~ ^(pgb_cpu|cl_wait_max|maxwait_ms|sv_active_max)= ]] && EXTRAS[$i]="${EXTRAS[$i]%%=*}="; done
  fi
  # context switches per transaction: the cost per unit of work, comparable across modes with different throughput
  tps=$(awk '/^progress:/ { t = $2 + 0; if (t > w) { s += $4; n++ } } END { if (n) printf "%.1f", s / n }' w="$WARM_S" "$dir/pgbench.out")
  local cs; cs=$(prom "sum(rate(ep_pg_container_ctx_switches_total{$pgc}[$w]))" "$b")
  EXTRAS+=(--extra "ctxsw_per_txn=$(awk -v c="$cs" -v t="$tps" 'BEGIN { if (c == "" || t == "" || t == 0) print ""; else printf "%.2f", c / t }')")
}

one_run() {   # one_run <part> <mode:clients:pool:churn> <rep>
  local part=$1 mode c pool churn rep=$3 testid t0 t1 st=ok d dir labels
  IFS=: read -r mode c pool churn <<<"$2"
  d=$DURATION; [ "$churn" = 1 ] && d=$CHURN_DURATION
  testid="s1-${part}-${mode}-c${c}"; [ "$mode" = pgbouncer ] && testid+="-p${pool}"; testid+="-n${rep}"
  dir="$OUT/runs/$testid"; mkdir -p "$dir"
  log "  $testid  (${d}s)"
  restart_pgbouncer "$pool"
  reset_db
  sleep "$GAP"
  labels="part=\"$part\",mode=\"$mode\",clients=\"$c\",pool=\"$([ "$mode" = pgbouncer ] && echo "$pool" || echo none)\",testid=\"$testid\""
  t0=$(date +%s)
  run_pgbench "$mode" "$c" "$churn" "$dir" "$labels" "$d" || st=FAILED
  t1=$(date +%s)
  record "$testid" "$part" "$t0" "$t1" "$st"
  sleep 3   # one more scrape (1 s interval) before the window is read
  # steady window: from WARM_S after the first transaction to the end. pgbench's -T clock starts only after all
  # connections are open, so the connection time is added to t0 first.
  local conn_s; conn_s=$(awk -F'= ' '/^initial connection time/ { printf "%d", $2 / 1000 }' "$dir/pgbench.out")
  collect_after_run "$mode" "$(( t0 + ${conn_s:-0} + WARM_S ))" "$t1" "$dir"
  python3 "$ANALYZE" pgbench --stdout "$dir/pgbench.out" --log "$dir/txlog.*" --testid "$testid" --phase "$part" \
    --warm-s "$WARM_S" --var "mode=$mode" --var "clients=$c" \
    --var "pool=$([ "$mode" = pgbouncer ] && echo "$pool" || echo none)" --var "churn=$churn" \
    "${EXTRAS[@]}" --out "$SUMMARY_TSV" || log "WARN: analyze.py failed for $testid"
  gzip -f "$dir"/txlog.* 2>/dev/null || true   # the raw logs stay, compressed (they are tens of MB)
  [ "$st" = ok ] || log "WARN: $testid: pgbench exited non-zero (see $dir/pgbench.out)"
}

# ---- 6. Main -------------------------------------------------------------------------------------------------------
preflight
mkdir -p "$OUT/runs"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
start_stack
setup_schema
env_snapshot
start_pg_exporters
for rep in $(seq 1 "$REPEATS"); do
  for p in $PARTS; do
    for cs in $(rotate $((rep - 1)) $(cases "$p")); do one_run "$p" "$cs" "$rep"; done
  done
done

[ -s "$SUMMARY_TSV" ] && python3 "$ANALYZE" table "$SUMMARY_TSV"
log "done. Zoom Grafana to the windows in $RUNS_TSV."
