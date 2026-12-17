#!/usr/bin/env bash
# S4 Partition pruning and retention, on S1's experiment-only Postgres (pg-s1, compose profile s1, database s1):
# two tables with the SAME rows and the same indexes, ev_flat (a plain table) and ev_part (range-partitioned by month
# on ts, 12 partitions + DEFAULT), then three parts:
#   query      5 query shapes x 2 tables: with the partition key (one hour + tenant, one whole month), without it
#              (a tenant's newest rows, one row by id) and with the key inside a function. Latency in a closed loop,
#              then EXPLAIN ANALYZE of the custom and the generic plan (planning time, partitions scanned, buffers)
#   many       a 2M-row table ev_many with 10 / 100 / 1000 / 5000 partitions: create/load/index/drop time, planning
#              time pruned / generic / unpruned / INSERT, first query on a new connection, backend memory, locks
#   retention  remove one month: DELETE from ev_flat vs DETACH + DROP of the month's partition of ev_part, with a
#              background reader; then wait for autovacuum, then VACUUM. Duration, WAL, disk before/after, dead rows
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh
#         PARTS="query" REPEATS=1 ROWS=2000000 QUERY_S=5 RESULTS_NAME=s4-trial ./run.sh     plumbing trial (~5 min)
#         ./run.sh                                                                             the full experiment
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="S4"
RESULTS_NAME="${RESULTS_NAME:-s4-$(date +%Y%m%d-%H%M)}"
PARTS="${PARTS:-query many retention}"       # retention last: it removes months from ev_flat / ev_part
REPEATS="${REPEATS:-3}"
ROWS="${ROWS:-20000000}"                     # rows in ev_flat and in ev_part (the PRD says 100M: disk-limited here)
QUERIES="${QUERIES:-key_hour key_month tenant_latest by_id func_day}"
TABLES="${TABLES:-ev_flat ev_part}"
QUERY_S="${QUERY_S:-15}"; CONC="${CONC:-2}"; PROBES="${PROBES:-5}"
MANY_N="${MANY_N:-10 100 1000 5000}"; MANY_ROWS="${MANY_ROWS:-2000000}"; MANY_S="${MANY_S:-10}"
RETENTION="${RETENTION:-delete drop}"        # delete = ev_flat DELETE, drop = ev_part DETACH + DROP
AV_WAIT_S="${AV_WAIT_S:-60}"                 # retention: seconds to see whether autovacuum starts by itself
BG_QUERY="${BG_QUERY:-key_hour}"             # retention: the background reader's query
KEEP_DATA="${KEEP_DATA:-0}"                  # 1 = keep the tables and pg-s1 running at the end
GAP="${GAP:-3}"
LOAD_CPUS="${LOAD_CPUS:-3,9,4,10}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
DRY_RUN="${DRY_RUN:-0}"

PG_CONTAINER=ep-pg-s1; DB=s1

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
DRIVER="$HERE/driver.mjs"
COMPOSE=(docker compose -f "$REPO/infra/compose/docker-compose.yml" --profile s1)
TEXTFILE_DIR="$REPO/infra/compose/textfile"
TEXTFILE="$TEXTFILE_DIR/ep_s4_driver.prom"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[s4 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for p in $PARTS; do [[ "$p" =~ ^(query|many|retention)$ ]] || die "unknown part '$p'"; done
[ "$REPEATS" -le 11 ] || die "REPEATS > 11: the retention part removes one month per repeat"

cases() {
  local q t
  case $1 in
    query) for q in $QUERIES; do for t in $TABLES; do echo "$t:$q"; done; done ;;
    many) echo $MANY_N | tr ' ' '\n' ;;
    retention) echo $RETENTION | tr ' ' '\n' ;;
  esac
}
secs_of() {   # rough seconds per run, for the plan
  case $1 in
    query) echo $(( QUERY_S + GAP + 8 )) ;;                 # + probes (func_day probes take longer)
    many) echo $(( MANY_S + 20 + 30 * 2 )) ;;               # + build and drop (5000 partitions: about a minute)
    retention) echo $(( AV_WAIT_S + 60 + GAP * 3 )) ;;      # + DELETE and VACUUM of a month of ev_flat
  esac
}

# ---- 3. Plan -----------------------------------------------------------------------------------------------------
n_runs=0; secs=$(( ROWS / 100000 + 60 ))  # setup: about 1 s per 100k rows for both tables + indexes
for p in $PARTS; do n=$(cases "$p" | wc -l); n_runs=$(( n_runs + n * REPEATS )); secs=$(( secs + n * REPEATS * $(secs_of "$p") )); done
need_gb=$(( (ROWS * 2 * 150 + MANY_ROWS * 300) / 1000000000 + 2 ))
log "S4 plan: $PG_CONTAINER (database $DB), ev_flat and ev_part with $ROWS rows each (about $need_gb GB of disk incl. WAL headroom)"
for p in $PARTS; do log "  $p: $(cases "$p" | tr '\n' ' ')"; done
log "  $REPEATS repeats, $n_runs runs + setup, about $(( secs / 60 )) min; results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  for p in $PARTS; do for rep in $(seq 1 "$REPEATS"); do log "  $p rep $rep: $(rotate $((rep - 1)) $(cases "$p"))"; done; done
  [[ " $PARTS " == *" retention "* ]] && log "  retention removes month 1..$REPEATS (Jan..) from both tables, one per repeat"
  log "DRY_RUN=1: nothing was started or measured"
  exit 0
fi

# ---- 4. Helpers --------------------------------------------------------------------------------------------------
set -a; . "$REPO/infra/compose/.env"; set +a
export PGUSER="$POSTGRES_USER" PGPASSWORD="$POSTGRES_PASSWORD" PGDATABASE="$DB"

prom() {
  curl -fsS --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode "query=$1" --data-urlencode "time=$2" 2>/dev/null \
    | jq -r '.data.result[0].value[1] // empty' 2>/dev/null | awk '{ if ($1 == "NaN") print ""; else printf "%.6g", $1 }'
}
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }
ip_of() { docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}' "$1" | awk '{print $1}'; }
q() { psql -XAtq -h "$PGHOST" -v ON_ERROR_STOP=1 -c "$1"; }
ms_since() { echo $(( (${EPOCHREALTIME/[.,]/} - $1) / 1000 )); }
now_us() { echo "${EPOCHREALTIME/[.,]/}"; }
# every relation of a table: itself + its partitions (pg_partition_tree() returns no rows for a plain table)
tree() { echo "(SELECT relid FROM pg_partition_tree('$1') UNION SELECT '$1'::regclass)"; }
wal() { q "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint"; }
size_of() { q "SELECT coalesce(sum(pg_total_relation_size(relid)), 0)::bigint FROM $(tree "$1") p"; }
dead_of() { q "SELECT coalesce(sum(n_dead_tup), 0) FROM pg_stat_user_tables s JOIN $(tree "$1") p ON p.relid = s.relid"; }
vac_of() { q "SELECT coalesce(sum(autovacuum_count), 0) || ' ' || coalesce(sum(vacuum_count), 0) FROM pg_stat_user_tables s JOIN $(tree "$1") p ON p.relid = s.relid"; }

wait_healthy() {
  local s
  for _ in $(seq 1 60); do
    s=$(docker inspect -f '{{.State.Health.Status}}' "$1" 2>/dev/null || true)
    [ "$s" = healthy ] && return 0
    sleep 1
  done
  die "$1 did not become healthy (docker logs $1)"
}

preflight() {
  for c in docker node psql jq curl taskset python3 awk df; do command -v "$c" >/dev/null || die "'$c' not found"; done
  [ -f "$REPO/infra/compose/.env" ] || die "infra/compose/.env missing"
  node -e "require('module').createRequire('$REPO/packages/pg/package.json')('pg')" 2>/dev/null || die "node-postgres missing (pnpm install)"
  local free_gb; free_gb=$(df -BG --output=avail "$(docker info -f '{{.DockerRootDir}}' 2>/dev/null || echo /)" | tail -1 | tr -dc 0-9)
  [ "$free_gb" -ge "$need_gb" ] || die "only $free_gb GB free on the docker disk, S4 needs about $need_gb GB (lower ROWS)"
  curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null || log "WARN: Prometheus not ready: the dashboard stays empty (summaries still work)"
  curl -fsS --max-time 3 localhost:9100/metrics >/dev/null || log "WARN: node_exporter not reachable on :9100: no textfile metrics"
}

EXPORTER_PIDS=()
start_stack() {
  log "starting $PG_CONTAINER (profile s1)"
  "${COMPOSE[@]}" up -d --no-deps pg-s1 >/dev/null
  wait_healthy "$PG_CONTAINER"
  export PGHOST; PGHOST=$(ip_of "$PG_CONTAINER")
  # CPU, memory and disk of the container (S1 options); table sizes, dead rows, vacuum, WAL (pg-table-exporter.sh,
  # added by S4); what the backends wait on (pg-activity-exporter.sh, S1: lock waits during DETACH)
  PG_CONTAINER="$PG_CONTAINER" OUT_NAME=ep_pg_container_s4.prom LABEL_CONTAINER=1 TEXTFILE_DIR="$TEXTFILE_DIR" \
    "$REPO/infra/scripts/pg-container-exporter.sh" 2>>"$OUT/exporters.log" & EXPORTER_PIDS+=($!)
  OUT_NAME=ep_pg_tablestat_s4.prom TABLES='ev_%' TEXTFILE_DIR="$TEXTFILE_DIR" \
    "$REPO/infra/scripts/pg-table-exporter.sh" 2>>"$OUT/exporters.log" & EXPORTER_PIDS+=($!)
  OUT_NAME=ep_pg_activity_s4.prom TEXTFILE_DIR="$TEXTFILE_DIR" \
    "$REPO/infra/scripts/pg-activity-exporter.sh" 2>>"$OUT/exporters.log" & EXPORTER_PIDS+=($!)
}

BG_PID=""
cleanup() {
  [ -n "$BG_PID" ] && kill -TERM "$BG_PID" 2>/dev/null; wait "$BG_PID" 2>/dev/null || true
  for p in "${EXPORTER_PIDS[@]}"; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -f "$TEXTFILE" "$TEXTFILE.tmp"
  if [ "$KEEP_DATA" = 1 ]; then log "KEEP_DATA=1: tables and $PG_CONTAINER kept"; return; fi
  if [ -n "${PGHOST:-}" ]; then
    log "dropping ev_flat, ev_part, ev_many (about $need_gb GB back) and stopping $PG_CONTAINER"
    q "DROP TABLE IF EXISTS ev_flat, ev_part, ev_many" >/dev/null 2>&1 || log "WARN: could not drop the S4 tables"
    q "CHECKPOINT" >/dev/null 2>&1 || true
  fi
  "${COMPOSE[@]}" stop pg-s1 >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'exit 130' INT TERM

env_snapshot() {
  {
    echo "experiment: $EXP_ID   date: $(date -Is)"
    echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
    echo "kernel: $(uname -r)   node: $(node -v)   psql: $(psql --version)"
    echo "postgres: $(q 'SHOW server_version') in $PG_CONTAINER ($(docker inspect -f '{{.HostConfig.CpusetCpus}} cpus quota {{.HostConfig.NanoCpus}} mem {{.HostConfig.Memory}}' "$PG_CONTAINER"))"
    for s in shared_buffers work_mem max_connections max_locks_per_transaction autovacuum_vacuum_scale_factor \
             autovacuum_vacuum_threshold autovacuum_naptime enable_partition_pruning plan_cache_mode jit max_wal_size; do
      echo "  $s: $(q "SHOW $s")"
    done
    echo "disk free: $(df -h --output=avail "$(docker info -f '{{.DockerRootDir}}')" | tail -1)"
    echo "settings: PARTS=[$PARTS] REPEATS=$REPEATS ROWS=$ROWS QUERIES=[$QUERIES] TABLES=[$TABLES] QUERY_S=$QUERY_S CONC=$CONC PROBES=$PROBES"
    echo "          MANY_N=[$MANY_N] MANY_ROWS=$MANY_ROWS MANY_S=$MANY_S RETENTION=[$RETENTION] AV_WAIT_S=$AV_WAIT_S BG_QUERY=$BG_QUERY GAP=$GAP LOAD_CPUS=$LOAD_CPUS"
  } > "$OUT/env.txt"
}

# The rows: id 1..N; ts spread evenly over 2026 (row i at 2026-01-01 + i/N of the year), so every month has about
# N/12 rows; tenant_id a fixed pseudo-random 0..999; payload 20 characters. Same function for every table.
gen_rows() {   # gen_rows <n>  -> a SELECT producing the rows
  echo "SELECT i, ((i * 7919) % 1000)::int, timestamptz '2026-01-01 00:00:00+00' + (i - 1) * (interval '365 days' / $1),
               (i % 8)::smallint, substr(md5(i::text), 1, 20)
        FROM generate_series(1, $1) AS i"
}
COLS="id bigint NOT NULL, tenant_id int NOT NULL, ts timestamptz NOT NULL, kind smallint NOT NULL, payload text NOT NULL"

setup() {
  local t0 l_flat l_part i_flat i_part
  log "setup: ev_flat and ev_part with $ROWS rows each"
  q "DROP TABLE IF EXISTS ev_flat, ev_part, ev_many" >/dev/null
  q "CREATE TABLE ev_flat ($COLS)" >/dev/null
  q "CREATE TABLE ev_part ($COLS) PARTITION BY RANGE (ts)" >/dev/null
  # 12 monthly partitions (names like the repo's helpers: <t>_pYYYYMM) and a DEFAULT, as EventPulse does
  q "DO \$\$ BEGIN FOR m IN 0..11 LOOP
       EXECUTE format('CREATE TABLE ev_part_p%s PARTITION OF ev_part FOR VALUES FROM (%L) TO (%L)',
         to_char(date '2026-01-01' + m * interval '1 month', 'YYYYMM'),
         timestamptz '2026-01-01 00:00+00' + m * interval '1 month', timestamptz '2026-01-01 00:00+00' + (m + 1) * interval '1 month');
     END LOOP; END \$\$; CREATE TABLE ev_part_default PARTITION OF ev_part DEFAULT" >/dev/null
  # load first, indexes after (faster, and both tables get the same freshly built indexes)
  t0=$(now_us); q "INSERT INTO ev_flat $(gen_rows "$ROWS")" >/dev/null; l_flat=$(ms_since "$t0")
  t0=$(now_us); q "INSERT INTO ev_part SELECT * FROM ev_flat" >/dev/null; l_part=$(ms_since "$t0")
  t0=$(now_us); q "ALTER TABLE ev_flat ADD PRIMARY KEY (id, ts); CREATE INDEX ev_flat_tenant_ts ON ev_flat (tenant_id, ts)" >/dev/null; i_flat=$(ms_since "$t0")
  t0=$(now_us); q "ALTER TABLE ev_part ADD PRIMARY KEY (id, ts); CREATE INDEX ev_part_tenant_ts ON ev_part (tenant_id, ts)" >/dev/null; i_part=$(ms_since "$t0")
  # VACUUM: visibility map set (index-only scans possible) and statistics, the same for both
  q "VACUUM ANALYZE ev_flat" >/dev/null; q "VACUUM ANALYZE ev_part" >/dev/null; q "CHECKPOINT" >/dev/null
  printf 'table\trows\tload_ms\tindex_ms\ttotal_bytes\theap_bytes\tindex_bytes\tpartitions\n' >"$OUT/setup.tsv"
  for t in ev_flat ev_part; do
    printf '%s\t%s\t%s\t%s\t%s\n' "$t" "$ROWS" "$([ $t = ev_flat ] && echo "$l_flat" || echo "$l_part")" "$([ $t = ev_flat ] && echo "$i_flat" || echo "$i_part")" \
      "$(q "SELECT sum(pg_total_relation_size(relid)) || E'\t' || sum(pg_table_size(relid)) || E'\t' || sum(pg_indexes_size(relid)) || E'\t' || (count(*) - 1) FROM $(tree "$t") p")" >>"$OUT/setup.tsv"
  done
  python3 "$ANALYZE" table --all "$OUT/setup.tsv" 2>/dev/null || column -t "$OUT/setup.tsv"
}

driver() {   # driver <testid> <part> <args...>
  local testid=$1 part=$2; shift 2
  taskset -c "$LOAD_CPUS" node "$DRIVER" --testid "$testid" --part "$part" --rows "$ROWS" --probes "$PROBES" \
    --textfile "$TEXTFILE" --out "$OUT/runs/$testid.json" "$@" 2>>"$OUT/driver.log"
}
summarize() {   # summarize <part> <json> <extras...>
  local part=$1 j=$2; shift 2
  [ -s "$j" ] || { log "WARN: no result $j"; return 0; }
  python3 "$ANALYZE" jsonrow --json "$j" "$@" --out "$OUT/summary-$part.tsv" || log "WARN: analyze.py failed for $j"
}

# ---- 5. Parts ----------------------------------------------------------------------------------------------------
run_query() {   # run_query <table:query> <rep>
  local t=${1%%:*} qn=${1##*:} rep=$2 testid t0 t1 st=ok
  testid="s4-query-$t-$qn-n$rep"; log "  $testid"
  sleep "$GAP"
  # one call outside the window: the table's pages for this query shape are in memory for both tables alike
  taskset -c "$LOAD_CPUS" node "$DRIVER" --mode query --table "$t" --query "$qn" --rows "$ROWS" --duration 1 --concurrency 1 --probes 1 --out /dev/null 2>/dev/null || true
  t0=$(date +%s)
  driver "$testid" query --mode query --table "$t" --query "$qn" --duration "$QUERY_S" --concurrency "$CONC" || st=FAILED
  t1=$(date +%s)
  record "$testid" query "$t0" "$t1" "$st"
  summarize query "$OUT/runs/$testid.json" --extra "pg_cpu_s=$(prom "sum(increase(ep_pg_container_cpu_seconds_total{container=\"$PG_CONTAINER\"}[$(( t1 - t0 ))s]))" "$t1")" \
    --extra "disk_read_mb=$(prom "sum(increase(ep_pg_container_disk_bytes_total{container=\"$PG_CONTAINER\",direction=\"read\"}[$(( t1 - t0 ))s])) / 2^20" "$t1")"
}

run_many() {   # run_many <N> <rep>
  local n=$1 rep=$2 testid="s4-many-p$1-n$2" t0 t1 st=ok ddl load idx drop
  log "  $testid  ($MANY_ROWS rows in $n partitions)"
  q "DROP TABLE IF EXISTS ev_many" >/dev/null
  q "CREATE TABLE ev_many ($COLS) PARTITION BY RANGE (ts)" >/dev/null
  # N equal ranges over 2026; the last one ends at 2027-01-01 exactly
  t0=$(now_us)
  q "DO \$\$ DECLARE a timestamptz; b timestamptz; BEGIN FOR k IN 0..$(( n - 1 )) LOOP
       a := timestamptz '2026-01-01 00:00+00' + k * (interval '365 days' / $n);
       b := CASE WHEN k = $(( n - 1 )) THEN timestamptz '2027-01-01 00:00+00' ELSE timestamptz '2026-01-01 00:00+00' + (k + 1) * (interval '365 days' / $n) END;
       EXECUTE format('CREATE TABLE ev_many_%s PARTITION OF ev_many FOR VALUES FROM (%L) TO (%L)', k, a, b);
     END LOOP; END \$\$" >/dev/null
  ddl=$(ms_since "$t0")
  t0=$(now_us); q "INSERT INTO ev_many $(gen_rows "$MANY_ROWS")" >/dev/null; load=$(ms_since "$t0")
  t0=$(now_us); q "ALTER TABLE ev_many ADD PRIMARY KEY (id, ts); CREATE INDEX ev_many_tenant_ts ON ev_many (tenant_id, ts)" >/dev/null; idx=$(ms_since "$t0")
  q "VACUUM ANALYZE ev_many" >/dev/null
  sleep "$GAP"
  t0=$(date +%s)
  driver "$testid" many --mode plan --table ev_many --rows "$MANY_ROWS" --duration "$MANY_S" --concurrency 1 || st=FAILED
  t1=$(date +%s)
  record "$testid" many "$t0" "$t1" "$st"
  local bytes; bytes=$(size_of ev_many)
  t0=$(now_us); q "DROP TABLE ev_many" >/dev/null; drop=$(ms_since "$t0")
  summarize many "$OUT/runs/$testid.json" --extra "partitions=$n" --extra "create_ms=$ddl" --extra "load_ms=$load" \
    --extra "index_ms=$idx" --extra "drop_ms=$drop" --extra "total_mb=$(( bytes / 1048576 ))"
}

run_retention() {   # run_retention <delete|drop> <rep>
  local v=$1 rep=$2 testid="s4-retention-$1-n$2" t tbl m0 m1 part t0 t1 st=ok
  local w0 w1 w2 b0 b1 b2 b3 d1 av0 av1 op_ms vac_ms rows rc av_started
  m0=$(date -u -d "2026-$(printf %02d "$rep")-01" +%F); m1=$(date -u -d "$m0 +1 month" +%F)
  part="ev_part_p$(date -u -d "$m0" +%Y%m)"
  case $v in delete) tbl=ev_flat ;; drop) tbl=ev_part ;; esac
  log "  $testid  (month $m0 from $tbl)"
  q "CHECKPOINT" >/dev/null; sleep "$GAP"
  rows=$(q "SELECT count(*) FROM $tbl WHERE ts >= '$m0' AND ts < '$m1'")
  b0=$(size_of "$tbl"); read -r av0 _ <<<"$(vac_of "$tbl")"
  # background reader on the same table during the operation (until SIGTERM)
  taskset -c "$LOAD_CPUS" node "$DRIVER" --testid "$testid-bg" --part retention --mode bg --table "$tbl" --query "$BG_QUERY" \
    --rows "$ROWS" --concurrency 1 --textfile "$TEXTFILE" --out "$OUT/runs/$testid-bg.json" 2>>"$OUT/driver.log" &
  BG_PID=$!
  sleep "$GAP"
  t0=$(date +%s); w0=$(wal)
  local s; s=$(now_us)
  case $v in
    # one statement, one transaction: every row is marked dead (xmax) and WAL-logged; the space stays in the table
    delete) q "DELETE FROM ev_flat WHERE ts >= '$m0' AND ts < '$m1'" >/dev/null || st=FAILED ;;
    # DETACH (one short transaction, ACCESS EXCLUSIVE on the parent: Postgres refuses CONCURRENTLY with a DEFAULT
    # partition, like in services/partition-maint) then DROP: the files are unlinked
    drop) q "SET lock_timeout = '5s'; ALTER TABLE ev_part DETACH PARTITION $part" >/dev/null && q "DROP TABLE $part" >/dev/null || st=FAILED ;;
  esac
  op_ms=$(ms_since "$s"); w1=$(wal); b1=$(size_of "$tbl"); d1=$(dead_of "$tbl")
  sleep "$GAP"
  kill -TERM "$BG_PID" 2>/dev/null; wait "$BG_PID" 2>/dev/null || true; BG_PID=""
  # does autovacuum come by itself? (threshold: autovacuum_vacuum_threshold + scale_factor x live rows, per partition)
  av_started=no
  for _ in $(seq 1 "$AV_WAIT_S"); do
    [ "$(q "SELECT count(*) FROM pg_stat_progress_vacuum v JOIN $(tree "$tbl") p ON p.relid = v.relid")" != 0 ] && { av_started=yes; break; }
    read -r av1 _ <<<"$(vac_of "$tbl")"; [ "$av1" != "$av0" ] && { av_started=yes; break; }
    sleep 1
  done
  # wait for a running autovacuum to finish, then a manual VACUUM (what an operator would run)
  for _ in $(seq 1 600); do [ "$(q "SELECT count(*) FROM pg_stat_progress_vacuum v JOIN $(tree "$tbl") p ON p.relid = v.relid")" = 0 ] && break; sleep 1; done
  s=$(now_us); w1b=$(wal)
  q "VACUUM $tbl" >/dev/null || st=FAILED
  vac_ms=$(ms_since "$s"); w2=$(wal); b2=$(size_of "$tbl")
  t1=$(date +%s)
  record "$testid" retention "$t0" "$t1" "$st"
  local thr; thr=$(q "SELECT round(current_setting('autovacuum_vacuum_threshold')::int + current_setting('autovacuum_vacuum_scale_factor')::float * max(c.reltuples)) FROM pg_class c JOIN $(tree "$tbl") p ON p.relid = c.oid WHERE c.relkind = 'r'")
  local bgp99 bgmax; bgp99=$(jq -r '.p99_ms // empty' "$OUT/runs/$testid-bg.json" 2>/dev/null || true); bgmax=$(jq -r '.max_ms // empty' "$OUT/runs/$testid-bg.json" 2>/dev/null || true)
  jq -nc --arg t "$testid" --arg v "$v" --arg tbl "$tbl" --arg m "$m0" --arg rows "$rows" --arg op "$op_ms" \
    --arg wop "$(( (w1 - w0) / 1048576 ))" --arg b0 "$(( b0 / 1048576 ))" --arg b1 "$(( b1 / 1048576 ))" --arg b2 "$(( b2 / 1048576 ))" \
    --arg d1 "$d1" --arg avs "$av_started" --arg thr "$thr" --arg vac "$vac_ms" --arg wvac "$(( (w2 - w1b) / 1048576 ))" \
    --arg bgp99 "$bgp99" --arg bgmax "$bgmax" --arg st "$st" \
    '{testid:$t, phase:"retention", variant:$v, table:$tbl, month:$m, rows_removed:$rows, op_ms:$op, op_wal_mb:$wop,
      mb_before:$b0, mb_after_op:$b1, mb_after_vacuum:$b2, dead_rows_after_op:$d1, autovacuum_threshold:$thr,
      autovacuum_started:$avs, vacuum_ms:$vac, vacuum_wal_mb:$wvac, bg_p99_ms:$bgp99, bg_max_ms:$bgmax,
      verdict:$st}' >"$OUT/runs/$testid.json"
  summarize retention "$OUT/runs/$testid.json"
}

# ---- 6. Main -----------------------------------------------------------------------------------------------------
mkdir -p "$OUT/runs"
preflight
start_stack
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
env_snapshot
[[ " $PARTS " == *" query "* || " $PARTS " == *" retention "* ]] && setup
# part by part (all repeats of a part before the next part): retention changes the tables, so it comes last
for p in $PARTS; do
  for rep in $(seq 1 "$REPEATS"); do
    for c in $(rotate $((rep - 1)) $(cases "$p")); do "run_$p" "$c" "$rep"; done
  done
done

for f in "$OUT"/summary-*.tsv; do [ -s "$f" ] && { echo; log "$(basename "$f")"; python3 "$ANALYZE" table --all "$f"; }; done
log "done. Zoom Grafana to the windows in $RUNS_TSV."
