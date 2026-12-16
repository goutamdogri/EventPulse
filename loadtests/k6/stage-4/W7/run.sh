#!/usr/bin/env bash
# W7 Bad ordering key: one command for the whole experiment.
#
# For every variant, per repeat, in an order rotated by one per repeat:
#   1. create  eventpulse_w7.raw_<variant> (sql/create.sql) and fill it with CH_ROWS rows (sql/load.sql): 1,000 skewed
#              tenants, 21 skewed types, 30 days, the SAME rows in every variant (hashes of the row number)
#   2. merges  wait until the table's background merges stop (at most MERGE_WAIT_S); merge count and time from part_log
#   3. sizes   parts, rows, disk (and the projection's disk), marks, the primary index in memory
#   4. explain EXPLAIN indexes = 1 of each query -> explain/<variant>_<query>.txt (first repeat only)
#   5. queries sql/q1..q4: WARMUP untimed runs, then WARM timed runs each; costs from system.query_log
#   6. drop    the table (one table exists at a time; CH_KEEP=1 keeps them, then make w7-drop)
#
# Variants:  base     ORDER BY (tenant_id, type, occurred_at, event_id)                        = events_raw today
#            minmax   base + a minmax skipping index on occurred_at
#            proj     base + a projection holding the rows again ORDER BY occurred_at
#            timekey  ORDER BY (toStartOfHour(occurred_at), tenant_id, type, occurred_at, event_id)
#
# Usage (from the repo root or from this folder):
#   DRY_RUN=1 ./run.sh                                                the plan and the time estimate; changes nothing
#   CH_REPS=1 CH_ROWS=5M VARIANTS="base timekey" WARM=3 RESULTS_NAME=w7-trial ./run.sh   plumbing trial (never quoted)
#   ./run.sh                                                          the full experiment
#
# Env (defaults in brackets):
#   RESULTS_NAME [w7-<date>]  CH_ROWS [50M]  VARIANTS [base minmax proj timekey]  CH_REPS [3]  WARMUP [2]  WARM [10]
#   MERGE_WAIT_S [900]  CH_KEEP [0]  MIN_FREE_DISK_GB [10]  DRY_RUN [0]
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../../.." && pwd)
cd "$REPO"

RESULTS_NAME=${RESULTS_NAME:-w7-$(date +%Y%m%d-%H%M)}
CH_ROWS=${CH_ROWS:-50M}
VARIANTS=${VARIANTS:-base minmax proj timekey}
CH_REPS=${CH_REPS:-3}
WARMUP=${WARMUP:-2}
WARM=${WARM:-10}
MERGE_WAIT_S=${MERGE_WAIT_S:-900}
CH_KEEP=${CH_KEEP:-0}
MIN_FREE_DISK_GB=${MIN_FREE_DISK_GB:-10}
DRY_RUN=${DRY_RUN:-0}

OUT="$HERE/results/$RESULTS_NAME"
CH_DB=eventpulse_w7
TENANT=bench_0                       # the heaviest tenant (~10 % of the rows)
TYPE=type_0                          # the most frequent type (~22 %)
HOUR_FROM='2026-11-27 23:00:00.000'  # the newest hour of the 30 days
DAY_FROM='2026-11-27 00:00:00.000'   # the newest day
END_TS='2026-11-28 00:00:00.000'

log() { printf '[w7 %(%H:%M:%S)T] %s\n' -1 "$*"; }
die() { log "ERROR: $*"; exit 1; }
chq() { docker exec -i ep-clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" "$@"' sh "$@"; }
num() { case "$1" in *[kK]) echo $(( ${1%[kK]} * 1000 )) ;; *M) echo $(( ${1%M} * 1000000 )) ;; *) echo "$1" ;; esac; }
order_of() { case "$1" in timekey) echo '(toStartOfHour(occurred_at), tenant_id, type, occurred_at, event_id)' ;; base|minmax|proj) echo '(tenant_id, type, occurred_at, event_id)' ;; *) die "unknown variant $1" ;; esac; }
extra_of() {
  case "$1" in
    minmax) echo ', INDEX occ_minmax occurred_at TYPE minmax GRANULARITY 1' ;;
    proj) echo ', PROJECTION by_time (SELECT * ORDER BY occurred_at)' ;;
    *) echo '' ;;
  esac
}
# sets P to the query's --param_ arguments (an array: the timestamps contain spaces)
params_of() {
  case "$1" in
    q1) P=("--param_tenant=$TENANT" "--param_from=$HOUR_FROM" "--param_to=$END_TS") ;;
    q2) P=("--param_from=$HOUR_FROM" "--param_to=$END_TS") ;;
    q3) P=("--param_type=$TYPE" "--param_from=$DAY_FROM" "--param_to=$END_TS") ;;
    q4) P=("--param_tenant=$TENANT" "--param_type=$TYPE") ;;
  esac
}

N=$(num "$CH_ROWS")
read -r -a VARS <<< "$VARIANTS"
for v in "${VARS[@]}"; do order_of "$v" >/dev/null; done

plan() {
  # rough: ~2M rows/s to generate (the projection writes the rows twice), merges about as long again, queries small
  local per=$(( N / 2000000 * 2 + 4 * (WARMUP + WARM) + 30 ))
  log "plan: ${#VARS[@]} variants [$VARIANTS] x $CH_REPS repeats, $N rows each (one table at a time), $WARMUP + $WARM runs of 4 queries"
  log "  about $(( ${#VARS[@]} * CH_REPS * per / 60 )) min (+ the projection variant's double write), about $(( N * 70 / 1000000000 + 1 )) GB of disk at a time"
  log "  results -> $OUT"
}

preflight() {
  [ "$(docker inspect -f '{{.State.Running}}' ep-clickhouse 2>/dev/null)" = true ] || die "container ep-clickhouse is not running (make ch-up)"
  [ "$(docker inspect -f '{{.State.Running}}' ep-prometheus 2>/dev/null)" = true ] || log "WARNING: ep-prometheus is not running: the dashboard will be empty (the TSV files are still complete)"
  local free; free=$(( $(df --output=avail -B1 /var/lib/docker 2>/dev/null | tail -1 || df --output=avail -B1 / | tail -1) / 1000000000 ))
  [ "$free" -ge "$MIN_FREE_DISK_GB" ] || die "only ${free} GB of disk free (need $MIN_FREE_DISK_GB)"
}

record_env() {
  {
    echo "date: $(date -Iseconds)"
    echo "git: $(git rev-parse --short HEAD)$(git diff --quiet || echo ' (dirty)')"
    echo "kernel: $(uname -r)  cpus: $(nproc)  memory: $(awk '/MemTotal/ {printf "%.1f GiB", $2 / 1048576}' /proc/meminfo)"
    echo "clickhouse: $(chq -q 'SELECT version()')  limits: $(docker inspect -f 'cpus={{.HostConfig.NanoCpus}} mem={{.HostConfig.Memory}}' ep-clickhouse)"
    echo "CH_ROWS=$CH_ROWS VARIANTS=\"$VARIANTS\" CH_REPS=$CH_REPS WARMUP=$WARMUP WARM=$WARM TENANT=$TENANT TYPE=$TYPE"
    chq -q "SELECT name || '=' || value FROM system.settings WHERE name IN ('max_threads','use_query_cache','use_skip_indexes','optimize_use_projections') ORDER BY name" | sed 's/^/  /'
  } > "$OUT/env.txt"
}

measure() {
  local rep=$1 v=$2 table="raw_$2" qid t0 t1 t2 st=OK
  t0=$(date +%s)
  log "rep $rep: $table"
  chq -q "DROP TABLE IF EXISTS $CH_DB.$table"
  sed -e "s/__TABLE__/$CH_DB.$table/" -e "s/__ORDER__/$(order_of "$v")/" -e "s/__EXTRA__/$(extra_of "$v")/" "$HERE/sql/create.sql" | grep -v '^--' | chq --multiquery || return 1
  local start_ts; start_ts=$(chq -q "SELECT toString(now64(3))")
  qid="w7-ins-$rep-$v-$t0"
  chq --database "$CH_DB" --query_id "$qid" --param_table="$table" --param_n="$N" < "$HERE/sql/load.sql" || return 1
  t1=$(date +%s)

  local waited=0 quiet=0
  while [ "$waited" -lt "$MERGE_WAIT_S" ]; do
    if [ "$(chq -q "SELECT count() FROM system.merges WHERE database = '$CH_DB' AND table = '$table'")" = 0 ]; then
      quiet=$(( quiet + 1 )); [ "$quiet" -ge 2 ] && break
    else quiet=0; fi
    sleep 2; waited=$(( waited + 2 ))
  done
  [ "$waited" -ge "$MERGE_WAIT_S" ] && { log "  merges still running after $MERGE_WAIT_S s"; st=MERGES_RUNNING; }
  t2=$(date +%s)
  chq -q "SYSTEM FLUSH LOGS"

  local sizes proj ins merges r_rows r_parts r_disk r_pk r_marks ims imem
  sizes=$(chq -q "SELECT sum(rows), count(), sum(bytes_on_disk), sum(primary_key_bytes_in_memory), sum(marks) FROM system.parts WHERE active AND database = '$CH_DB' AND table = '$table' FORMAT TSV")
  proj=$(chq -q "SELECT sum(bytes_on_disk) FROM system.projection_parts WHERE active AND database = '$CH_DB' AND table = '$table'")
  ins=$(chq -q "SELECT query_duration_ms, memory_usage FROM system.query_log WHERE type = 'QueryFinish' AND event_date >= yesterday() AND query_id = '$qid' FORMAT TSV")
  merges=$(chq -q "SELECT count(), sum(duration_ms) FROM system.part_log WHERE event_type = 'MergeParts' AND database = '$CH_DB' AND table = '$table' AND event_time_microseconds >= toDateTime64('$start_ts', 3) FORMAT TSV")
  read -r r_rows r_parts r_disk r_pk r_marks <<< "$sizes"
  read -r ims imem <<< "${ins:-	}"
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$rep" "$v" "$r_rows" "$r_parts" "$r_disk" "${proj:-0}" "$r_marks" "$r_pk" "$ims" "$imem" "$merges" "$(( t2 - t1 ))" >> "$OUT/tables.tsv"
  log "  loaded in $(( t1 - t0 )) s, merges settled after $(( t2 - t1 )) s: $r_parts parts, $(( r_disk / 1048576 )) MB (projection $(( ${proj:-0} / 1048576 )) MB), $r_marks marks"

  local q i prefix
  for q in q1 q2 q3 q4; do
    params_of "$q"
    if [ "$rep" = 1 ]; then
      { echo "-- $v $q: EXPLAIN indexes = 1"; grep -v '^--' "$HERE/sql/$q.sql" | sed '1s/^/EXPLAIN indexes = 1 /' | chq --database "$CH_DB" --param_table="$table" "${P[@]}"; } > "$OUT/explain/${v}_$q.txt" 2>&1 || true
    fi
    for (( i = 0; i < WARMUP; i++ )); do chq --database "$CH_DB" --param_table="$table" "${P[@]}" < "$HERE/sql/$q.sql" > /dev/null; done
    prefix="w7-$rep-$v-$q-$t0"
    for (( i = 0; i < WARM; i++ )); do chq --database "$CH_DB" --query_id "$prefix-$i" --param_table="$table" "${P[@]}" < "$HERE/sql/$q.sql" > /dev/null; done
  done
  chq -q "SYSTEM FLUSH LOGS"
  for q in q1 q2 q3 q4; do
    prefix="w7-$rep-$v-$q-$t0"
    chq -q "SELECT '$rep', '$v', '$q', count(), quantileExact(0.5)(query_duration_ms), quantileExact(0.95)(query_duration_ms),
                   quantileExact(0.5)(read_rows), quantileExact(0.5)(read_bytes), quantileExact(0.5)(memory_usage),
                   quantileExact(0.5)(ProfileEvents['SelectedMarks']), quantileExact(0.5)(ProfileEvents['SelectedParts']),
                   arrayStringConcat(any(projections), ','), any(result_rows), toString(cityHash64(groupArray(result_bytes)))
            FROM system.query_log WHERE type = 'QueryFinish' AND event_date >= yesterday() AND startsWith(query_id, '$prefix-') FORMAT TSV" >> "$OUT/summary.tsv"
  done
  tail -n 4 "$OUT/summary.tsv" | awk -F'\t' '{ printf "  %s: p50 %s ms, read %s rows, %s marks%s\n", $3, $5, $7, $10, ($12 != "" ? ", projection " $12 : "") }'
  [ "$CH_KEEP" = 1 ] || chq -q "DROP TABLE IF EXISTS $CH_DB.$table"
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$rep" "$v" "$t0" "$t1" "$t2" "$(date +%s)" "$st" >> "$OUT/runs.tsv"
}

# ---- main ------------------------------------------------------------------------------------------------------
plan
if [ "$DRY_RUN" = 1 ]; then
  log "DRY_RUN=1: nothing was created, loaded or measured"
  exit 0
fi

preflight
mkdir -p "$OUT/explain"
record_env
[ -f "$OUT/tables.tsv" ] || printf 'rep\tvariant\trows\tparts\tbytes_on_disk\tprojection_bytes\tmarks\tpk_bytes\tinsert_ms\tinsert_mem_bytes\tmerges\tmerge_ms\tmerge_wait_s\n' > "$OUT/tables.tsv"
[ -f "$OUT/summary.tsv" ] || printf 'rep\tvariant\tquery\tn\tp50_ms\tp95_ms\tread_rows\tread_bytes\tmemory_bytes\tselected_marks\tselected_parts\tprojections\tresult_rows\tresult_hash\n' > "$OUT/summary.tsv"
[ -f "$OUT/runs.tsv" ] || printf 'rep\tvariant\tstart_epoch\tloaded_epoch\tmerged_epoch\tend_epoch\tstatus\n' > "$OUT/runs.tsv"
chq -q "CREATE DATABASE IF NOT EXISTS $CH_DB"

status=0
for (( rep = 1; rep <= CH_REPS; rep++ )); do
  k=$(( (rep - 1) % ${#VARS[@]} ))
  for (( j = 0; j < ${#VARS[@]}; j++ )); do
    v=${VARS[$(( (k + j) % ${#VARS[@]} ))]}
    if ! measure "$rep" "$v"; then
      log "  variant $v failed"; status=1
      printf '%s\t%s\t\t\t\t%s\tERROR\n' "$rep" "$v" "$(date +%s)" >> "$OUT/runs.tsv"
    fi
  done
done

log "done: $OUT"
for f in tables.tsv summary.tsv; do
  log "$f"
  python3 loadtests/k6/analyze.py table "$OUT/$f" 2>/dev/null | cut -c1-220 || column -t -s $'\t' "$OUT/$f" | cut -c1-220
done
log "charts: make w7-chart NAME=$RESULTS_NAME"
exit $status
