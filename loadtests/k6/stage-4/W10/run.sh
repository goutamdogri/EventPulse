#!/usr/bin/env bash
# W10 Partition granularity: one command for the whole experiment.
#
# For every variant, per repeat, in an order rotated by one per repeat, one table eventpulse_w10.raw_<variant>
# (events_raw's columns and sort key, plain MergeTree) goes through:
#   1. base     CH_ROWS rows over 30 days [2026-10-29, 2026-11-28) in one INSERT ... SELECT FROM numbers; the merges
#               are left to settle (at most MERGE_WAIT_S)
#   2. live     LIVE_INSERTS inserts of LIVE_BATCH rows, back to back, like the sink: most rows in the newest hour
#               (2026-11-27 23:00), LATE_PCT % of them late by up to LATE_MAX_H hours (skewed towards small
#               lateness), so every insert also writes into older partitions. Active parts sampled every 2 s
#   3. queries  q1..q3 right after the live inserts (merges still running), WARMUP + WARM runs each
#   4. settle   wait for the merges (at most MERGE_WAIT_S), then q1..q3 again
#   5. drop     remove the oldest day (2026-10-29) the way each variant has to: hour = DROP PARTITION x 24,
#               day = DROP PARTITION x 1, month = ALTER TABLE ... DELETE (a mutation that rewrites the month's parts)
#   6. the table is dropped (CH_KEEP=1 keeps it, then make w10-drop)
#
# Variants:  hour   PARTITION BY toYYYYMMDD(occurred_at) * 100 + toHour(occurred_at)   (~720 partitions)
#            day    PARTITION BY toYYYYMMDD(occurred_at)                                (30 partitions, events_raw today)
#            month  PARTITION BY toYYYYMM(occurred_at)                                  (2 partitions)
# Every row is a hash of its row number, so every variant and repeat holds exactly the same rows.
#
# Usage (from the repo root or from this folder):
#   DRY_RUN=1 ./run.sh                                                         the plan; changes nothing
#   CH_REPS=1 CH_ROWS=2M LIVE_INSERTS=50 WARM=3 RESULTS_NAME=w10-trial ./run.sh  plumbing trial (never quoted)
#   ./run.sh                                                                   the full experiment
#
# Env (defaults in brackets):
#   RESULTS_NAME [w10-<date>]  VARIANTS [hour day month]  CH_REPS [3]  CH_ROWS [20M]
#   LIVE_INSERTS [300]  LIVE_BATCH [2000]  LATE_PCT [5]  LATE_MAX_H [168]  WARMUP [2]  WARM [10]
#   MERGE_WAIT_S [600]  SAMPLE_S [2]  CH_KEEP [0]  MIN_FREE_DISK_GB [10]  DRY_RUN [0]
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../../.." && pwd)
cd "$REPO"

RESULTS_NAME=${RESULTS_NAME:-w10-$(date +%Y%m%d-%H%M)}
VARIANTS=${VARIANTS:-hour day month}
CH_REPS=${CH_REPS:-3}
CH_ROWS=${CH_ROWS:-20M}
LIVE_INSERTS=${LIVE_INSERTS:-300}
LIVE_BATCH=${LIVE_BATCH:-2000}
LATE_PCT=${LATE_PCT:-5}
LATE_MAX_H=${LATE_MAX_H:-168}
WARMUP=${WARMUP:-2}
WARM=${WARM:-10}
MERGE_WAIT_S=${MERGE_WAIT_S:-600}
SAMPLE_S=${SAMPLE_S:-2}
CH_KEEP=${CH_KEEP:-0}
MIN_FREE_DISK_GB=${MIN_FREE_DISK_GB:-10}
DRY_RUN=${DRY_RUN:-0}

OUT="$HERE/results/$RESULTS_NAME"
CH_DB=eventpulse_w10
TENANT=bench_0                       # the heaviest tenant (~10 % of the rows)
HOUR_FROM='2026-11-27 23:00:00.000'  # the newest hour: where the live rows land
DAY_FROM='2026-11-27 00:00:00.000'
END_TS='2026-11-28 00:00:00.000'
DROP_DAY=20261029                    # the oldest day, removed in step 5

log() { printf '[w10 %(%H:%M:%S)T] %s\n' -1 "$*"; }
die() { log "ERROR: $*"; exit 1; }
chq() { docker exec -i ep-clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" "$@"' sh "$@"; }
num() { case "$1" in *[kK]) echo $(( ${1%[kK]} * 1000 )) ;; *M) echo $(( ${1%M} * 1000000 )) ;; *) echo "$1" ;; esac; }
part_of() {
  case "$1" in
    hour) echo 'toYYYYMMDD(occurred_at) * 100 + toHour(occurred_at)' ;;
    day) echo 'toYYYYMMDD(occurred_at)' ;;
    month) echo 'toYYYYMM(occurred_at)' ;;
    *) die "unknown variant $1" ;;
  esac
}
params_of() {
  case "$1" in
    q1) P=("--param_tenant=$TENANT" "--param_from=$HOUR_FROM" "--param_to=$END_TS") ;;
    q2) P=("--param_from=$DAY_FROM" "--param_to=$END_TS") ;;
    q3) P=("--param_tenant=$TENANT") ;;
  esac
}

N=$(num "$CH_ROWS")
LATE_MAX_MS=$(( LATE_MAX_H * 3600000 ))
read -r -a VARS <<< "$VARIANTS"
for v in "${VARS[@]}"; do part_of "$v" >/dev/null; done

# One row per number, shaped like clickhouse/generator/generate.sql (1,000 tenants skewed so bench_0 has ~10 %, 21
# skewed types). __TS__ is the occurred_at expression.
ROW="concat('bench_', toString(toUInt32(pow((cityHash64(number, 1) % 1000000) / 1000000, 3) * 1000))) AS tenant_id,
  reinterpretAsUUID(concat(reinterpretAsFixedString(cityHash64(number, 9)), reinterpretAsFixedString(cityHash64(number, 10)))) AS event_id,
  concat('type_', toString(toUInt32(pow((cityHash64(number, 2) % 1000000) / 1000000, 2) * 21))) AS type,
  __TS__ AS occurred_at,
  (cityHash64(number, 4) % 100000) / 100 AS value,
  concat('{\"i\":', toString(number), '}') AS payload"
TS_BASE="toDateTime64('2026-10-29 00:00:00', 3, 'UTC') + toIntervalMillisecond(cityHash64(number, 3) % 2592000000)"
# live: the newest hour, minus a lateness for LATE_PCT % of the rows: pow(u, 3) x LATE_MAX_MS (median LATE_MAX_H / 8)
TS_LIVE="toDateTime64('2026-11-27 23:00:00', 3, 'UTC') + toIntervalMillisecond(cityHash64(number, 3) % 3600000)
  - toIntervalMillisecond(if(cityHash64(number, 7) % 100 < $LATE_PCT, toUInt64(pow((cityHash64(number, 8) % 1000000) / 1000000, 3) * $LATE_MAX_MS), 0))"
ROW_BASE=${ROW//__TS__/$TS_BASE}
ROW_LIVE=${ROW//__TS__/$TS_LIVE}
COLS='tenant_id, event_id, type, occurred_at, value, payload'

plan() {
  local per=$(( N / 2000000 * 3 + LIVE_INSERTS / 3 + 2 * 3 * (WARMUP + WARM) + 90 ))
  log "plan: ${#VARS[@]} variants [$VARIANTS] x $CH_REPS repeats, one table at a time; results -> $OUT"
  log "  base $N rows over 30 days; live $LIVE_INSERTS inserts x $LIVE_BATCH rows ($(( LIVE_INSERTS * LIVE_BATCH )) rows), $LATE_PCT % late by up to $LATE_MAX_H h"
  log "  q1..q3 x ($WARMUP + $WARM) runs, unsettled and settled; then the oldest day removed"
  log "  about $(( ${#VARS[@]} * CH_REPS * per / 60 )) min (the hour variant's merges dominate; up to $MERGE_WAIT_S s per settle), about $(( N * 70 / 1000000000 + 1 )) GB of disk at a time"
  return 0
}

preflight() {
  [ "$(docker inspect -f '{{.State.Running}}' ep-clickhouse 2>/dev/null)" = true ] || die "container ep-clickhouse is not running (make ch-up)"
  [ "$(docker inspect -f '{{.State.Running}}' ep-prometheus 2>/dev/null)" = true ] || log "WARNING: ep-prometheus is not running: the dashboard will be empty (the TSV files are still complete)"
  local free; free=$(( $(df --output=avail -B1 /var/lib/docker 2>/dev/null | tail -1 || df --output=avail -B1 / | tail -1) / 1000000000 ))
  [ "$free" -ge "$MIN_FREE_DISK_GB" ] || die "only ${free} GB of disk free (need $MIN_FREE_DISK_GB)"
  return 0
}

record_env() {
  {
    echo "date: $(date -Iseconds)"
    echo "git: $(git rev-parse --short HEAD)$(git diff --quiet || echo ' (dirty)')"
    echo "kernel: $(uname -r)  cpus: $(nproc)  memory: $(awk '/MemTotal/ {printf "%.1f GiB", $2 / 1048576}' /proc/meminfo)"
    echo "clickhouse: $(chq -q 'SELECT version()')  limits: $(docker inspect -f 'cpus={{.HostConfig.NanoCpus}} mem={{.HostConfig.Memory}}' ep-clickhouse)"
    echo "VARIANTS=\"$VARIANTS\" CH_REPS=$CH_REPS CH_ROWS=$CH_ROWS LIVE_INSERTS=$LIVE_INSERTS LIVE_BATCH=$LIVE_BATCH LATE_PCT=$LATE_PCT LATE_MAX_H=$LATE_MAX_H WARMUP=$WARMUP WARM=$WARM TENANT=$TENANT"
    chq -q "SELECT name || '=' || value FROM system.merge_tree_settings WHERE name IN ('parts_to_delay_insert','parts_to_throw_insert','max_parts_in_total','max_bytes_to_merge_at_max_space_in_pool','number_of_free_entries_in_pool_to_lower_max_size_of_merge') ORDER BY name" | sed 's/^/  /'
    chq -q "SELECT name || '=' || value FROM system.server_settings WHERE name IN ('background_pool_size','background_merges_mutations_concurrency_ratio') ORDER BY name" 2>/dev/null | sed 's/^/  /' || true
    chq -q "SELECT name || '=' || value FROM system.settings WHERE name IN ('max_threads','max_partitions_per_insert_block','use_query_cache') ORDER BY name" | sed 's/^/  /'
  } > "$OUT/env.txt"
}

# Active parts of the table every SAMPLE_S seconds -> timeline.tsv (runs in the background)
sampler() {
  local rep=$1 v=$2 phase=$3 table=$4 t0; t0=$(date +%s)
  while :; do
    chq -q "SELECT '$rep', '$v', '$phase', toUnixTimestamp(now()), toUnixTimestamp(now()) - $t0, sum(c), max(c), count(),
              (SELECT count() FROM system.merges WHERE database = '$CH_DB' AND table = '$table')
            FROM (SELECT partition_id, count() AS c FROM system.parts WHERE active AND database = '$CH_DB' AND table = '$table' GROUP BY partition_id) FORMAT TSV" >> "$OUT/timeline.tsv" 2>/dev/null || true
    sleep "$SAMPLE_S"
  done
}
SP=
start_sampler() { sampler "$@" & SP=$!; }
stop_sampler() { [ -n "$SP" ] && { kill "$SP" 2>/dev/null || true; wait "$SP" 2>/dev/null || true; }; SP=; }
trap stop_sampler EXIT

# Waits until the table has had no merge for two checks in a row; echoes the seconds waited (MERGE_WAIT_S = gave up)
settle() {
  local table=$1 waited=0 quiet=0
  while [ "$waited" -lt "$MERGE_WAIT_S" ]; do
    if [ "$(chq -q "SELECT count() FROM system.merges WHERE database = '$CH_DB' AND table = '$table'")" = 0 ]; then
      quiet=$(( quiet + 1 )); [ "$quiet" -ge 2 ] && break
    else quiet=0; fi
    sleep 2; waited=$(( waited + 2 ))
  done
  echo "$waited"
}

queries() {
  local rep=$1 v=$2 state=$3 table=$4 tag=$5 q i prefix
  for q in q1 q2 q3; do
    params_of "$q"
    if [ "$rep" = 1 ]; then
      { echo "-- $v $state $q: EXPLAIN indexes = 1"; grep -v '^--' "$HERE/sql/$q.sql" | sed '1s/^/EXPLAIN indexes = 1 /' | chq --database "$CH_DB" --param_table="$table" "${P[@]}"; } > "$OUT/explain/${v}_${state}_$q.txt" 2>&1 || true
    fi
    for (( i = 0; i < WARMUP; i++ )); do chq --database "$CH_DB" --param_table="$table" "${P[@]}" < "$HERE/sql/$q.sql" > /dev/null; done
    prefix="w10-$rep-$v-$state-$q-$tag"
    for (( i = 0; i < WARM; i++ )); do chq --database "$CH_DB" --query_id "$prefix-$i" --param_table="$table" "${P[@]}" < "$HERE/sql/$q.sql" > /dev/null; done
  done
  chq -q "SYSTEM FLUSH LOGS"
  for q in q1 q2 q3; do
    prefix="w10-$rep-$v-$state-$q-$tag"
    chq -q "SELECT '$rep', '$v', '$state', '$q', count(), quantileExact(0.5)(query_duration_ms), quantileExact(0.95)(query_duration_ms),
                   quantileExact(0.5)(read_rows), quantileExact(0.5)(read_bytes), quantileExact(0.5)(memory_usage),
                   quantileExact(0.5)(ProfileEvents['SelectedMarks']), quantileExact(0.5)(ProfileEvents['SelectedParts']),
                   any(result_rows), toString(cityHash64(groupArray(result_bytes)))
            FROM system.query_log WHERE type = 'QueryFinish' AND event_date >= yesterday() AND startsWith(query_id, '$prefix-') FORMAT TSV" >> "$OUT/summary.tsv"
  done
  tail -n 3 "$OUT/summary.tsv" | awk -F'\t' '{ printf "  %s %s: p50 %s ms, read %s rows, %s parts\n", $3, $4, $6, $8, $12 }'
}

measure() {
  local rep=$1 v=$2 table="raw_$2" t0 t1 t2 t3 t4 t5 st=OK qp
  t0=$(date +%s); qp="w10-$rep-$v-$t0"
  log "rep $rep: $table (PARTITION BY $(part_of "$v"))"
  chq --multiquery <<SQL || return 1
DROP TABLE IF EXISTS $CH_DB.$table;
CREATE TABLE $CH_DB.$table (
  tenant_id LowCardinality(String), event_id UUID, type LowCardinality(String), occurred_at DateTime64(3, 'UTC'),
  value Float64, payload String CODEC(ZSTD(3))
) ENGINE = MergeTree PARTITION BY $(part_of "$v") ORDER BY (tenant_id, type, occurred_at, event_id)
SQL

  # 1. base load
  local b0; b0=$(chq -q "SELECT toString(now64(3))")
  chq --database "$CH_DB" --query_id "$qp-base" -q "INSERT INTO $table ($COLS) SELECT $ROW_BASE FROM numbers($N)
    SETTINGS max_insert_block_size = 2000000, min_insert_block_size_rows = 2000000, max_partitions_per_insert_block = 1000" || return 1
  t1=$(date +%s)
  local bw; bw=$(settle "$table"); [ "$bw" -ge "$MERGE_WAIT_S" ] && st=MERGES_RUNNING
  chq -q "SYSTEM FLUSH LOGS"
  local base_ins base_parts base_merges base_now
  base_ins=$(chq -q "SELECT query_duration_ms FROM system.query_log WHERE type = 'QueryFinish' AND event_date >= yesterday() AND query_id = '$qp-base'")
  base_parts=$(chq -q "SELECT countIf(event_type = 'NewPart'), countIf(event_type = 'MergeParts'), sumIf(duration_ms, event_type = 'MergeParts') FROM system.part_log WHERE database = '$CH_DB' AND table = '$table' AND event_time_microseconds >= toDateTime64('$b0', 3) FORMAT TSV")
  base_now=$(chq -q "SELECT count(), uniqExact(partition_id), sum(bytes_on_disk), sum(primary_key_bytes_in_memory) FROM system.parts WHERE active AND database = '$CH_DB' AND table = '$table' FORMAT TSV")
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$rep" "$v" "$N" "${base_ins:-}" "$base_parts" "$bw" "$base_now" >> "$OUT/tables.tsv"
  log "  base: $N rows in $(( t1 - t0 )) s, merges settled after $bw s; parts/partitions/bytes/pk: $base_now"

  # 2. live inserts, back to back, the sampler watching the parts
  local l0; l0=$(chq -q "SELECT toString(now64(3))")
  t2=$(date +%s)
  start_sampler "$rep" "$v" live "$table"
  {
    for (( k = 0; k < LIVE_INSERTS; k++ )); do
      echo "INSERT INTO $table ($COLS) SELECT $ROW_LIVE FROM numbers($(( N + k * LIVE_BATCH )), $LIVE_BATCH) SETTINGS max_partitions_per_insert_block = 1000, log_comment = '$qp-live';"
    done
  } | chq --database "$CH_DB" --multiquery || { stop_sampler; return 1; }
  t3=$(date +%s)
  log "  live: $LIVE_INSERTS inserts in $(( t3 - t2 )) s"

  # 3. queries on the unsettled table (the sampler keeps running: the merges go on meanwhile)
  queries "$rep" "$v" live "$table" "$t0"

  # 4. settle, queries again
  local sw; sw=$(settle "$table"); [ "$sw" -ge "$MERGE_WAIT_S" ] && st=MERGES_RUNNING
  t4=$(date +%s)
  stop_sampler
  chq -q "SYSTEM FLUSH LOGS"
  local live_q live_p peak settled merged
  live_q=$(chq -q "SELECT count(), quantileExact(0.5)(query_duration_ms), quantileExact(0.99)(query_duration_ms), sum(ProfileEvents['DelayedInserts']), sum(ProfileEvents['DelayedInsertsMilliseconds']) FROM system.query_log WHERE type = 'QueryFinish' AND event_date >= yesterday() AND log_comment = '$qp-live' FORMAT TSV")
  live_p=$(chq -q "SELECT count(), uniqExact(partition_id) FROM system.part_log WHERE event_type = 'NewPart' AND database = '$CH_DB' AND table = '$table' AND event_time_microseconds >= toDateTime64('$l0', 3) FORMAT TSV")
  peak=$(awk -F'\t' -v r="$rep" -v v="$v" '$1 == r && $2 == v && $3 == "live" { if ($6 > p) p = $6; if ($7 > m) m = $7 } END { printf "%d\t%d", p, m }' "$OUT/timeline.tsv")
  merged=$(chq -q "SELECT count(), sum(duration_ms), sum(read_rows), sum(read_bytes) FROM system.part_log WHERE event_type = 'MergeParts' AND database = '$CH_DB' AND table = '$table' AND event_time_microseconds >= toDateTime64('$l0', 3) FORMAT TSV")
  settled=$(chq -q "SELECT count(), max(c) FROM (SELECT partition_id, count() AS c FROM system.parts WHERE active AND database = '$CH_DB' AND table = '$table' GROUP BY partition_id) FORMAT TSV")
  local n_new; n_new=$(cut -f1 <<< "$live_p")
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$rep" "$v" "$LIVE_INSERTS" "$(( LIVE_INSERTS * LIVE_BATCH ))" "$(( t3 - t2 ))" "$live_q" "$live_p" \
    "$(awk -v a="$n_new" -v b="$LIVE_INSERTS" 'BEGIN { printf "%.1f", a / b }')" "$peak" "$sw" "$settled" "$merged" >> "$OUT/live.tsv"
  log "  live parts (new, partitions touched): $live_p; peak active parts / per partition: $peak; settled after $sw s: $settled; merges: $merged"
  queries "$rep" "$v" settled "$table" "$t0"

  # 5. remove the oldest day
  local before after d0 d1 method mut
  before=$(chq -q "SELECT count() FROM $CH_DB.$table")
  local m0; m0=$(chq -q "SELECT toString(now64(3))")
  case $v in
    hour)
      method="DROP PARTITION x 24"
      d0=$(date +%s%3N)
      for (( h = 0; h < 24; h++ )); do printf "ALTER TABLE %s.%s DROP PARTITION ID '%s%02d';\n" "$CH_DB" "$table" "$DROP_DAY" "$h"; done | chq --multiquery
      d1=$(date +%s%3N) ;;
    day)
      method="DROP PARTITION x 1"
      d0=$(date +%s%3N); chq -q "ALTER TABLE $CH_DB.$table DROP PARTITION ID '$DROP_DAY'"; d1=$(date +%s%3N) ;;
    month)
      method="ALTER DELETE (mutation)"
      d0=$(date +%s%3N)
      chq -q "ALTER TABLE $CH_DB.$table DELETE WHERE toYYYYMMDD(occurred_at) = $DROP_DAY SETTINGS mutations_sync = 2"
      d1=$(date +%s%3N) ;;
  esac
  after=$(chq -q "SELECT count() FROM $CH_DB.$table")
  chq -q "SYSTEM FLUSH LOGS"
  mut=$(chq -q "SELECT count(), sum(read_rows), sum(read_bytes), sum(size_in_bytes) FROM system.part_log WHERE event_type = 'MutatePart' AND database = '$CH_DB' AND table = '$table' AND event_time_microseconds >= toDateTime64('$m0', 3) FORMAT TSV")
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$rep" "$v" "$method" "$(( d1 - d0 ))" "$before" "$after" "$mut" >> "$OUT/lifecycle.tsv"
  log "  oldest day removed ($method) in $(( d1 - d0 )) ms: $before -> $after rows; mutated parts/rows/bytes read/written: $mut"
  t5=$(date +%s)

  [ "$CH_KEEP" = 1 ] || chq -q "DROP TABLE IF EXISTS $CH_DB.$table"
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$rep" "$v" "$t0" "$t1" "$t2" "$t3" "$t4" "$t5" "$st" >> "$OUT/runs.tsv"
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
[ -f "$OUT/tables.tsv" ] || printf 'rep\tvariant\tbase_rows\tbase_insert_ms\tbase_new_parts\tbase_merges\tbase_merge_ms\tbase_settle_s\tparts\tpartitions\tbytes_on_disk\tpk_bytes\n' > "$OUT/tables.tsv"
[ -f "$OUT/live.tsv" ] || printf 'rep\tvariant\tinserts\trows\tlive_s\tinserts_logged\tinsert_p50_ms\tinsert_p99_ms\tdelayed_inserts\tdelayed_ms\tnew_parts\tpartitions_touched\tparts_per_insert\tpeak_parts\tpeak_parts_in_partition\tsettle_s\tparts_settled\tmax_parts_in_partition_settled\tmerges\tmerge_ms\tmerged_rows\tmerged_bytes\n' > "$OUT/live.tsv"
[ -f "$OUT/summary.tsv" ] || printf 'rep\tvariant\tstate\tquery\tn\tp50_ms\tp95_ms\tread_rows\tread_bytes\tmemory_bytes\tselected_marks\tselected_parts\tresult_rows\tresult_hash\n' > "$OUT/summary.tsv"
[ -f "$OUT/lifecycle.tsv" ] || printf 'rep\tvariant\tmethod\tdrop_ms\trows_before\trows_after\tmutated_parts\tmutated_read_rows\tmutated_read_bytes\tmutated_written_bytes\n' > "$OUT/lifecycle.tsv"
[ -f "$OUT/timeline.tsv" ] || printf 'rep\tvariant\tphase\tepoch\tt_s\tactive_parts\tmax_parts_in_partition\tpartitions\tmerges_running\n' > "$OUT/timeline.tsv"
[ -f "$OUT/runs.tsv" ] || printf 'rep\tvariant\tstart_epoch\tloaded_epoch\tlive_epoch\tlive_end_epoch\tsettled_epoch\tend_epoch\tstatus\n' > "$OUT/runs.tsv"
chq -q "CREATE DATABASE IF NOT EXISTS $CH_DB"

status=0
for (( rep = 1; rep <= CH_REPS; rep++ )); do
  k=$(( (rep - 1) % ${#VARS[@]} ))
  for (( j = 0; j < ${#VARS[@]}; j++ )); do
    v=${VARS[$(( (k + j) % ${#VARS[@]} ))]}
    if ! measure "$rep" "$v"; then
      stop_sampler
      log "  variant $v failed"; status=1
      printf '%s\t%s\t\t\t\t\t\t%s\tERROR\n' "$rep" "$v" "$(date +%s)" >> "$OUT/runs.tsv"
    fi
  done
done

log "done: $OUT"
for f in tables.tsv live.tsv lifecycle.tsv summary.tsv; do
  log "$f"
  python3 loadtests/k6/analyze.py table "$OUT/$f" 2>/dev/null | cut -c1-220 || column -t -s $'\t' "$OUT/$f" | cut -c1-220
done
log "charts: make w10-chart NAME=$RESULTS_NAME"
exit $status
