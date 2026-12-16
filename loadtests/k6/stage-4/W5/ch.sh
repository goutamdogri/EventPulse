#!/usr/bin/env bash
# W5 Cardinality explosion, ClickHouse half. Called by run.sh (PHASES contains ch); can also run alone:
#   W5_OUT=<results dir> loadtests/k6/stage-4/W5/ch.sh
#
# For every (variant, cardinality) cell, per repeat, in an order rotated by one per repeat:
#   1. create  eventpulse_w5.raw_<variant>_<card> (sql/create.sql) and fill it with CH_ROWS rows (sql/load.sql),
#              CH_TENANTS tenants, <card> distinct types, 7 days. The INSERT's cost comes from system.query_log
#   2. merges  wait until ClickHouse's background merges of the table stop (at most MERGE_WAIT_S); count the merges
#              (system.part_log: how many, how long, how many bytes, peak memory)
#   3. sizes   parts, rows, disk, the type column's compressed and uncompressed bytes, the primary index in memory
#   4. queries sql/q1..q4: WARMUP untimed runs, then WARM timed runs each, costs from system.query_log
#   5. drop    the table (only one table exists at a time; CH_KEEP=1 keeps them)
#
# Variants:  lc       type LowCardinality(String), ORDER BY (tenant_id, type, occurred_at, event_id)   = events_raw
#            str      type String,                 same ORDER BY
#            hourkey  type String,                 ORDER BY (tenant_id, toStartOfHour(occurred_at), type, occurred_at, event_id)
#
# Env (defaults in brackets): W5_OUT (required), CH_ROWS [10M], CH_CARDS [20 100k 10M], CH_VARIANTS [lc str hourkey],
#   CH_TENANTS [1], CH_REPS [3], WARMUP [2], WARM [10], MERGE_WAIT_S [600], CH_KEEP [0], DRY_RUN [0]
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../../.." && pwd)
cd "$REPO"

OUT=${W5_OUT:?W5_OUT is not set (run loadtests/k6/stage-4/W5/run.sh)}
CH_ROWS=${CH_ROWS:-10M}
CH_CARDS=${CH_CARDS:-20 100k 10M}
CH_VARIANTS=${CH_VARIANTS:-lc str hourkey}
CH_REPS=${CH_REPS:-3}
CH_TENANTS=${CH_TENANTS:-1}   # 1 = one big tenant: enough rows per type and day for the sort key to matter at 10M rows
WARMUP=${WARMUP:-2}
WARM=${WARM:-10}
MERGE_WAIT_S=${MERGE_WAIT_S:-600}
CH_KEEP=${CH_KEEP:-0}
DRY_RUN=${DRY_RUN:-0}
CH_DB=eventpulse_w5
TENANT=tenant_0
TYPE=type_7                          # exists at every cardinality >= 8
HOUR_FROM='2026-11-27 23:00:00.000'  # the newest hour of the 7 days
DAY_FROM='2026-11-27 00:00:00.000'   # the newest day
END_TS='2026-11-28 00:00:00.000'

log() { printf '[w5-ch %(%H:%M:%S)T] %s\n' -1 "$*"; }
chq() { docker exec -i ep-clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" "$@"' sh "$@"; }
num() {
  case "$1" in
    *[kK]) echo $(( ${1%[kK]} * 1000 )) ;;
    *M) echo $(( ${1%M} * 1000000 )) ;;
    *) echo "$1" ;;
  esac
}
type_of() { case "$1" in lc) echo 'LowCardinality(String)' ;; str|hourkey) echo String ;; *) log "unknown variant $1"; exit 64 ;; esac; }
order_of() { case "$1" in hourkey) echo '(tenant_id, toStartOfHour(occurred_at), type, occurred_at, event_id)' ;; *) echo '(tenant_id, type, occurred_at, event_id)' ;; esac; }

N=$(num "$CH_ROWS")
cells=()
for v in $CH_VARIANTS; do type_of "$v" >/dev/null; for c in $CH_CARDS; do cells+=("$v:$c"); done; done

if [ "$DRY_RUN" = 1 ]; then
  log "ClickHouse half: ${#cells[@]} tables x $CH_REPS repeats of $N rows each (one table at a time), $WARMUP + $WARM runs of 4 queries per table"
  # rough: ~2M rows/s to generate, merges about as long again, 4 queries x (WARMUP + WARM) x ~0.5 s
  per=$(( N / 2000000 * 2 + 4 * (WARMUP + WARM) + 30 ))
  log "about $(( ${#cells[@]} * CH_REPS * per / 60 )) min, about $(( N * 60 / 1000000000 + 1 )) GB of disk at a time"
  exit 0
fi

TABLES="$OUT/ch_tables.tsv"; SUMMARY="$OUT/ch_summary.tsv"; RUNS="$OUT/ch_runs.tsv"
[ -f "$TABLES" ] || printf 'rep\tvariant\tcard\trows\tdistinct_types\tparts\tbytes_on_disk\ttype_bytes\ttype_uncompressed_bytes\tpk_bytes\tmarks\tinsert_ms\tinsert_mem_bytes\tmerges\tmerge_ms\tmerge_bytes\tmerge_peak_mem_bytes\tmerge_wait_s\n' > "$TABLES"
[ -f "$SUMMARY" ] || printf 'rep\tvariant\tcard\tquery\tn\tp50_ms\tp95_ms\tread_rows\tread_bytes\tmemory_bytes\tresult_rows\n' > "$SUMMARY"
[ -f "$RUNS" ] || printf 'rep\tvariant\tcard\tstart_epoch\tloaded_epoch\tmerged_epoch\tend_epoch\tstatus\n' > "$RUNS"

chq -q "CREATE DATABASE IF NOT EXISTS $CH_DB"

measure_cell() {
  local rep=$1 v=$2 c=$3 card table qid t0 t1 t2 st
  card=$(num "$c"); table="raw_${v}_${c}"; st=OK
  t0=$(date +%s)
  log "rep $rep: $table ($N rows, $card types)"
  chq -q "DROP TABLE IF EXISTS $CH_DB.$table"
  sed -e "s/__TABLE__/$CH_DB.$table/" -e "s/__TYPE__/$(type_of "$v")/" -e "s/__ORDER__/$(order_of "$v")/" "$HERE/sql/create.sql" | grep -v '^--' | chq --multiquery || return 1
  local start_ts; start_ts=$(chq -q "SELECT toString(now64(3))")
  qid="w5-ins-$rep-$table-$t0"
  chq --database "$CH_DB" --query_id "$qid" --param_table="$table" --param_n="$N" --param_card="$card" --param_tenants="$CH_TENANTS" < "$HERE/sql/load.sql" || return 1
  t1=$(date +%s)

  # background merges: done when no merge runs for this table twice in a row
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

  local sizes typecol ins merges distinct
  sizes=$(chq -q "SELECT sum(rows), count(), sum(bytes_on_disk), sum(primary_key_bytes_in_memory), sum(marks) FROM system.parts WHERE active AND database = '$CH_DB' AND table = '$table' FORMAT TSV")
  typecol=$(chq -q "SELECT data_compressed_bytes, data_uncompressed_bytes FROM system.columns WHERE database = '$CH_DB' AND table = '$table' AND name = 'type' FORMAT TSV")
  ins=$(chq -q "SELECT query_duration_ms, memory_usage FROM system.query_log WHERE type = 'QueryFinish' AND event_date >= yesterday() AND query_id = '$qid' FORMAT TSV")
  merges=$(chq -q "SELECT count(), sum(duration_ms), sum(size_in_bytes), max(peak_memory_usage) FROM system.part_log WHERE event_type = 'MergeParts' AND database = '$CH_DB' AND table = '$table' AND event_time_microseconds >= toDateTime64('$start_ts', 3) FORMAT TSV")
  distinct=$(chq -q "SELECT uniq(type) FROM $CH_DB.$table")
  local r_rows r_parts r_disk r_pk r_marks; read -r r_rows r_parts r_disk r_pk r_marks <<< "$sizes"
  local tb tu; read -r tb tu <<< "${typecol:-	}"
  local ims imem; read -r ims imem <<< "${ins:-	}"
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$rep" "$v" "$c" "$r_rows" "$distinct" "$r_parts" "$r_disk" "$tb" "$tu" "$r_pk" "$r_marks" "$ims" "$imem" "$merges" "$(( t2 - t1 ))" >> "$TABLES"
  log "  loaded in $(( t1 - t0 )) s, merges settled after $(( t2 - t1 )) s: $r_parts parts, $(( r_disk / 1048576 )) MB, type column $(( ${tb:-0} / 1048576 )) MB, $distinct types"

  # queries: warm-up, then timed runs; their costs from query_log
  local q i params prefix
  for q in q1 q2 q3 q4; do
    case $q in
      q1) params=(--param_from="$HOUR_FROM" --param_to="$END_TS") ;;
      q2) params=(--param_from="$DAY_FROM" --param_to="$END_TS") ;;
      q3) params=(--param_type="$TYPE") ;;
      q4) params=() ;;
    esac
    for (( i = 0; i < WARMUP; i++ )); do chq --database "$CH_DB" --param_table="$table" --param_tenant="$TENANT" "${params[@]}" < "$HERE/sql/$q.sql" > /dev/null; done
    prefix="w5-$rep-$table-$q-$t0"
    for (( i = 0; i < WARM; i++ )); do chq --database "$CH_DB" --query_id "$prefix-$i" --param_table="$table" --param_tenant="$TENANT" "${params[@]}" < "$HERE/sql/$q.sql" > /dev/null; done
  done
  chq -q "SYSTEM FLUSH LOGS"
  for q in q1 q2 q3 q4; do
    prefix="w5-$rep-$table-$q-$t0"
    chq -q "SELECT '$rep', '$v', '$c', '$q', count(), quantileExact(0.5)(query_duration_ms), quantileExact(0.95)(query_duration_ms),
                   quantileExact(0.5)(read_rows), quantileExact(0.5)(read_bytes), quantileExact(0.5)(memory_usage), any(result_rows)
            FROM system.query_log WHERE type = 'QueryFinish' AND event_date >= yesterday() AND startsWith(query_id, '$prefix-') FORMAT TSV" >> "$SUMMARY"
  done
  tail -n 4 "$SUMMARY" | awk -F'\t' '{ printf "  %s: p50 %s ms, read %s rows, %s MB memory\n", $4, $6, $8, int($10 / 1048576) }'
  [ "$CH_KEEP" = 1 ] || chq -q "DROP TABLE IF EXISTS $CH_DB.$table"
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$rep" "$v" "$c" "$t0" "$t1" "$t2" "$(date +%s)" "$st" >> "$RUNS"
}

for (( rep = 1; rep <= CH_REPS; rep++ )); do
  k=$(( (rep - 1) % ${#cells[@]} ))
  for (( j = 0; j < ${#cells[@]}; j++ )); do
    cell=${cells[$(( (k + j) % ${#cells[@]} ))]}
    if ! measure_cell "$rep" "${cell%%:*}" "${cell##*:}"; then
      log "  cell $cell failed"
      printf '%s\t%s\t%s\t\t\t\t%s\tERROR\n' "$rep" "${cell%%:*}" "${cell##*:}" "$(date +%s)" >> "$RUNS"
    fi
  done
done
log "ClickHouse half done: $TABLES, $SUMMARY"
