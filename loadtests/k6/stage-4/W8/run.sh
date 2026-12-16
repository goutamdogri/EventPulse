#!/usr/bin/env bash
# W8 Duplicates in ClickHouse: one command for the whole experiment. Three phases:
#
#   scn    how duplicates get into ClickHouse, and which layer stops them. For every (variant, scenario), per repeat,
#          a fresh table eventpulse_w8.<variant>_<scenario> with a small Path A view on it (countState per minute,
#          like clickhouse/migrations/0002_path_a.sql):
#            1. base load: SCN_ROWS rows as SCN_ROWS / BATCH inserts of BATCH rows, each with its own
#               insert_deduplication_token and deduplicate_blocks_in_dependent_materialized_views=1 (as the sink does)
#            2. the scenario re-inserts the LAST RETRY_BATCHES batches' rows:
#               notoken   the same batches again, no token (the sink with CH_DEDUP_TOKEN=false)
#               token     the same batches with the SAME tokens + MV dedup (a sink retry after a timeout)
#               reshaped  the same rows as RESHAPE_INTO batches with new tokens (a replay that cuts batches differently)
#               mvoff     the same batches with the same tokens, deduplicate_blocks_in_dependent_materialized_views=0
#            3. counts right away: rows, rows FINAL, distinct event ids, Path A's count; blocks ClickHouse dropped
#            4. OPTIMIZE TABLE ... FINAL (forces the merges), the counts again
#          Variants: rmt (ReplacingMergeTree(inserted_at), non_replicated_deduplication_window=1000 = events_raw),
#                    rmt0 (the same, window 0), plain (MergeTree, window 1000), plain0 (MergeTree, window 0)
#   final  what FINAL costs: eventpulse_w8.big (events_raw's engine and key) with BIG_ROWS rows, merges settled, then
#          merges STOPPED and DUP_PCT % of the rows re-inserted (new inserted_at). Queries with and without FINAL,
#          timed from system.query_log; then OPTIMIZE FINAL and the same queries on merged data
#   proc   Path B: tests/stream/bench/w8.bench.ts (through vitest.config.w8.ts): a pipeline on throw-away topics, a
#          stream with PROC_DUP_PCT % true duplicates, PROCESSOR_DEDUP=true / false; reference vs Path A vs Path B
#
# Usage (from the repo root or from this folder):
#   DRY_RUN=1 ./run.sh                                                         the plan; changes nothing
#   REPS=1 SCN_ROWS=200k BIG_ROWS=2M WARM=3 RESULTS_NAME=w8-trial ./run.sh     plumbing trial (never quoted)
#   ./run.sh                                                                   the full experiment
#
# Env (defaults in brackets):
#   RESULTS_NAME [w8-<date>]  PHASES [scn final proc]  REPS [3]
#   scn:   SCN_VARIANTS [rmt rmt0 plain plain0]  SCENARIOS [notoken token reshaped mvoff]  SCN_ROWS [1M]  BATCH [10k]
#          RETRY_BATCHES [10]  RESHAPE_INTO [4]
#   final: BIG_ROWS [20M]  DUP_PCT [5]  WARMUP [2]  WARM [10]  MERGE_WAIT_S [900]
#   proc:  PROC_EVENTS [20000]  PROC_DUP_PCT [10]  METRICS_PORT [8042]  SKIP_BUILD [0]  SKIP_MIGRATE [0]
#   CH_KEEP [0]  DRY_RUN [0]
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../../.." && pwd)
cd "$REPO"

RESULTS_NAME=${RESULTS_NAME:-w8-$(date +%Y%m%d-%H%M)}
PHASES=${PHASES:-scn final proc}
export REPS=${REPS:-3}
SCN_VARIANTS=${SCN_VARIANTS:-rmt rmt0 plain plain0}
SCENARIOS=${SCENARIOS:-notoken token reshaped mvoff}
SCN_ROWS=${SCN_ROWS:-1M}
BATCH=${BATCH:-10k}
RETRY_BATCHES=${RETRY_BATCHES:-10}
RESHAPE_INTO=${RESHAPE_INTO:-4}
BIG_ROWS=${BIG_ROWS:-20M}
DUP_PCT=${DUP_PCT:-5}
WARMUP=${WARMUP:-2}
WARM=${WARM:-10}
MERGE_WAIT_S=${MERGE_WAIT_S:-900}
export PROC_EVENTS=${PROC_EVENTS:-20000}
export PROC_DUP_PCT=${PROC_DUP_PCT:-10}
export METRICS_PORT=${METRICS_PORT:-8042}
SKIP_BUILD=${SKIP_BUILD:-0}
SKIP_MIGRATE=${SKIP_MIGRATE:-0}
CH_KEEP=${CH_KEEP:-0}
DRY_RUN=${DRY_RUN:-0}

OUT="$HERE/results/$RESULTS_NAME"
export W8_OUT="$OUT"
DB=eventpulse_w8
TENANT=bench_0
HOUR_FROM='2026-11-27 23:00:00.000'; DAY_FROM='2026-11-27 00:00:00.000'; END_TS='2026-11-28 00:00:00.000'

log() { printf '[w8 %(%H:%M:%S)T] %s\n' -1 "$*"; }
die() { log "ERROR: $*"; exit 1; }
has_phase() { [[ " $PHASES " == *" $1 "* ]]; }
count_words() { set -- $1; echo $#; }
chq() { docker exec -i ep-clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" "$@"' sh "$@"; }
num() { case "$1" in *[kK]) echo $(( ${1%[kK]} * 1000 )) ;; *M) echo $(( ${1%M} * 1000000 )) ;; *) echo "$1" ;; esac; }

N_SCN=$(num "$SCN_ROWS"); B=$(num "$BATCH"); N_BIG=$(num "$BIG_ROWS")
NB=$(( N_SCN / B ))
COLS='tenant_id, event_id, type, occurred_at, received_at, schema_version, value, has_value, source, payload, kafka_partition, kafka_offset'
# One deterministic row per number (hashes, a different seed per column): the same number always gives the same row,
# event id included, so a re-insert is a true duplicate. Shaped like clickhouse/generator/generate.sql. __DAY0__ and
# __SPAN__ (ms) set the time range: one day for scn (one part per insert), 30 days for final (row_for below).
ROW="concat('bench_', toString(toUInt32(pow((cityHash64(number, 1) % 1000000) / 1000000, 3) * 1000))) AS tenant_id,
  reinterpretAsUUID(concat(reinterpretAsFixedString(cityHash64(number, 9)), reinterpretAsFixedString(cityHash64(number, 10)))) AS event_id,
  concat('type_', toString(toUInt32(pow((cityHash64(number, 2) % 1000000) / 1000000, 2) * 21))) AS type,
  toDateTime64('__DAY0__', 3, 'UTC') + toIntervalMillisecond(cityHash64(number, 3) % __SPAN__) AS occurred_at,
  occurred_at + toIntervalMillisecond(cityHash64(number, 5) % 5000) AS received_at,
  toUInt16(1) AS schema_version,
  (cityHash64(number, 4) % 100000) / 100 AS value,
  toUInt8(1) AS has_value,
  CAST(NULL AS Nullable(String)) AS source,
  concat('{\"i\":', toString(number), '}') AS payload,
  toUInt16(number % 6) AS kafka_partition,
  number AS kafka_offset"

row_for() { local r=${ROW//__DAY0__/$1}; echo "${r//__SPAN__/$2}"; }
ROW_SCN=$(row_for '2026-11-27 00:00:00' 86400000)
ROW_BIG=$(row_for '2026-10-29 00:00:00' 2592000000)
engine_of() { case "$1" in rmt|rmt0) echo 'ReplacingMergeTree(inserted_at)' ;; plain|plain0) echo 'MergeTree' ;; *) die "unknown variant $1" ;; esac; }
window_of() { case "$1" in rmt|plain) echo 1000 ;; rmt0|plain0) echo 0 ;; esac; }

plan() {
  log "plan: phases [$PHASES], $REPS repeat(s); results -> $OUT"
  if has_phase scn; then
    log "  scn: $(count_words "$SCN_VARIANTS") variants [$SCN_VARIANTS] x $(count_words "$SCENARIOS") scenarios [$SCENARIOS] = $(( $(count_words "$SCN_VARIANTS") * $(count_words "$SCENARIOS") * REPS )) tables of $N_SCN rows ($NB inserts of $B), re-inserting the last $RETRY_BATCHES batches; ~$(( $(count_words "$SCN_VARIANTS") * $(count_words "$SCENARIOS") * REPS * 15 / 60 )) min"
  fi
  has_phase final && log "  final: $N_BIG rows + $DUP_PCT % duplicates unmerged, then merged; 6 queries x ($WARMUP + $WARM) runs x 2 states; ~$(( REPS * (N_BIG / 1000000 * 3 + 120) / 60 )) min"
  has_phase proc && log "  proc: $PROC_EVENTS events + $PROC_DUP_PCT % duplicates, PROCESSOR_DEDUP true / false x $REPS = $(( 2 * REPS )) runs, ~$(( 2 * REPS * 70 / 60 )) min; processor on :$METRICS_PORT"
  return 0
}

preflight() {
  [ "$(docker inspect -f '{{.State.Running}}' ep-clickhouse 2>/dev/null)" = true ] || die "container ep-clickhouse is not running (make up)"
  [ "$(docker inspect -f '{{.State.Running}}' ep-prometheus 2>/dev/null)" = true ] || log "WARNING: ep-prometheus is not running: the dashboard will be empty (the TSV files are still complete)"
  if has_phase proc; then
    local c
    for c in ep-kafka1 ep-schema-registry ep-postgres; do
      [ "$(docker inspect -f '{{.State.Running}}' "$c" 2>/dev/null)" = true ] || die "container $c is not running (make up)"
    done
    ss -ltn "sport = :$METRICS_PORT" | grep -q LISTEN && die "port $METRICS_PORT is in use (a processor of the live pipeline?)"
    [ -f services/sink-clickhouse/.env.test ] || die "services/sink-clickhouse/.env.test is missing (copy .env.test.example)"
  fi
  return 0
}

record_env() {
  {
    echo "date: $(date -Iseconds)"
    echo "git: $(git rev-parse --short HEAD)$(git diff --quiet || echo ' (dirty)')"
    echo "kernel: $(uname -r)  cpus: $(nproc)  memory: $(awk '/MemTotal/ {printf "%.1f GiB", $2 / 1048576}' /proc/meminfo)"
    echo "node: $(node --version)"
    echo "clickhouse: $(chq -q 'SELECT version()')  limits: $(docker inspect -f 'cpus={{.HostConfig.NanoCpus}} mem={{.HostConfig.Memory}}' ep-clickhouse)"
    echo "PHASES=\"$PHASES\" REPS=$REPS"
    echo "scn: SCN_VARIANTS=\"$SCN_VARIANTS\" SCENARIOS=\"$SCENARIOS\" SCN_ROWS=$SCN_ROWS BATCH=$BATCH RETRY_BATCHES=$RETRY_BATCHES RESHAPE_INTO=$RESHAPE_INTO"
    echo "final: BIG_ROWS=$BIG_ROWS DUP_PCT=$DUP_PCT WARMUP=$WARMUP WARM=$WARM"
    echo "proc: PROC_EVENTS=$PROC_EVENTS PROC_DUP_PCT=$PROC_DUP_PCT"
    chq -q "SELECT name || '=' || value FROM system.settings WHERE name IN ('insert_deduplicate','deduplicate_blocks_in_dependent_materialized_views','async_insert_deduplicate','do_not_merge_across_partitions_select_final','max_final_threads','max_threads') ORDER BY name" | sed 's/^/  /'
  } > "$OUT/env.txt"
}

# ---- scn -------------------------------------------------------------------------------------------------------
# INSERT statements for rows [from, from + n) as one batch, with the given settings
insert_sql() { # table from n settings
  printf "INSERT INTO %s (%s) SELECT %s FROM numbers(%s, %s) SETTINGS %s;\n" "$1" "$COLS" "$ROW_SCN" "$2" "$3" "$4"
}

scn_cell() {
  local rep=$1 v=$2 s=$3 t="$DB.${2}_${3}" qp="w8-scn-$1-$2-$3-$(date +%s)" k first n_re per
  local t0; t0=$(date +%s)
  chq --multiquery <<SQL || return 1
DROP TABLE IF EXISTS ${t}_mv; DROP TABLE IF EXISTS ${t}_mvt; DROP TABLE IF EXISTS $t;
CREATE TABLE $t (
  tenant_id LowCardinality(String), event_id UUID, type LowCardinality(String),
  occurred_at DateTime64(3, 'UTC'), received_at DateTime64(3, 'UTC'), inserted_at DateTime64(3, 'UTC') DEFAULT now64(3),
  schema_version UInt16, value Float64, has_value UInt8, source LowCardinality(Nullable(String)),
  payload String CODEC(ZSTD(3)), kafka_partition UInt16, kafka_offset UInt64
) ENGINE = $(engine_of "$v") PARTITION BY toYYYYMMDD(occurred_at) ORDER BY (tenant_id, type, occurred_at, event_id)
SETTINGS non_replicated_deduplication_window = $(window_of "$v");
CREATE TABLE ${t}_mvt (tenant_id LowCardinality(String), type LowCardinality(String), window_start DateTime('UTC'), cnt AggregateFunction(count))
ENGINE = AggregatingMergeTree PARTITION BY toYYYYMM(window_start) ORDER BY (tenant_id, type, window_start)
SETTINGS non_replicated_deduplication_window = 1000;
CREATE MATERIALIZED VIEW ${t}_mv TO ${t}_mvt AS
SELECT tenant_id, type, toStartOfMinute(occurred_at) AS window_start, countState() AS cnt FROM $t GROUP BY tenant_id, type, window_start;
SQL
  # 1. base load: one INSERT per batch, token "b<k>", MV dedup on (what the sink sends)
  {
    for (( k = 0; k < NB; k++ )); do
      insert_sql "$t" $(( k * B )) "$B" "insert_deduplication_token = 'b$k', deduplicate_blocks_in_dependent_materialized_views = 1, log_comment = '$qp-base'"
    done
  } | chq --multiquery || return 1
  # 2. the scenario: re-insert the rows of the last RETRY_BATCHES batches
  first=$(( NB - RETRY_BATCHES ))
  n_re=$(( RETRY_BATCHES * B ))
  {
    case $s in
      notoken)  for (( k = first; k < NB; k++ )); do insert_sql "$t" $(( k * B )) "$B" "log_comment = '$qp-dup'"; done ;;
      token)    for (( k = first; k < NB; k++ )); do insert_sql "$t" $(( k * B )) "$B" "insert_deduplication_token = 'b$k', deduplicate_blocks_in_dependent_materialized_views = 1, log_comment = '$qp-dup'"; done ;;
      mvoff)    for (( k = first; k < NB; k++ )); do insert_sql "$t" $(( k * B )) "$B" "insert_deduplication_token = 'b$k', deduplicate_blocks_in_dependent_materialized_views = 0, log_comment = '$qp-dup'"; done ;;
      reshaped) per=$(( n_re / RESHAPE_INTO ))
                for (( k = 0; k < RESHAPE_INTO; k++ )); do insert_sql "$t" $(( first * B + k * per )) "$per" "insert_deduplication_token = 'r$k', deduplicate_blocks_in_dependent_materialized_views = 1, log_comment = '$qp-dup'"; done ;;
      *) die "unknown scenario $s" ;;
    esac
  } | chq --multiquery || return 1
  local t1; t1=$(date +%s)
  # 3. counts before any forced merge
  local before after dropped fin=FINAL
  # a plain MergeTree has no FINAL (ClickHouse refuses it): there rows_final is just count(), nothing is collapsed
  case $v in plain*) fin= ;; esac
  before=$(chq -q "SELECT (SELECT count() FROM $t), (SELECT count() FROM $t $fin), (SELECT uniqExact(event_id) FROM $t), (SELECT countMerge(cnt) FROM ${t}_mvt), (SELECT count() FROM system.parts WHERE active AND database = '$DB' AND table = '${v}_${s}') FORMAT TSV")
  chq -q "SYSTEM FLUSH LOGS"
  dropped=$(chq -q "SELECT sum(ProfileEvents['DuplicatedInsertedBlocks']), countIf(log_comment = '$qp-dup' AND written_rows = 0) FROM system.query_log WHERE event_date >= yesterday() AND type = 'QueryFinish' AND log_comment = '$qp-dup' FORMAT TSV")
  # 4. force the merges, count again
  chq -q "OPTIMIZE TABLE $t FINAL" || true
  after=$(chq -q "SELECT (SELECT count() FROM $t), (SELECT countMerge(cnt) FROM ${t}_mvt) FORMAT TSV")
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$rep" "$v" "$s" "$N_SCN" "$n_re" "$before" "${dropped:-	}" "$after" "$(( t1 - t0 ))" >> "$OUT/scn.tsv"
  tail -n 1 "$OUT/scn.tsv" | awk -F'\t' '{ printf "  %s %s: rows %s, FINAL %s, ids %s, Path A %s (parts %s, dropped blocks %s); after OPTIMIZE rows %s, Path A %s\n", $2, $3, $6, $7, $8, $9, $10, $11, $13, $14 }'
  [ "$CH_KEEP" = 1 ] || chq --multiquery -q "DROP TABLE IF EXISTS ${t}_mv; DROP TABLE IF EXISTS ${t}_mvt; DROP TABLE IF EXISTS $t"
  printf '%s\tscn\t%s_%s\t%s\t%s\t%s\tOK\n' "$rep" "$v" "$s" "$t0" "$t1" "$(date +%s)" >> "$OUT/runs.tsv"
}

phase_scn() {
  [ -f "$OUT/scn.tsv" ] || printf 'rep\tvariant\tscenario\tbase_rows\treinserted_rows\trows\trows_final\tdistinct_ids\tpatha_cnt\tparts\tdup_blocks_dropped\tdup_inserts_written_0\trows_merged\tpatha_cnt_merged\tload_s\n' > "$OUT/scn.tsv"
  local -a cells=(); local v s rep k j
  for v in $SCN_VARIANTS; do engine_of "$v" >/dev/null; for s in $SCENARIOS; do cells+=("$v:$s"); done; done
  for (( rep = 1; rep <= REPS; rep++ )); do
    k=$(( (rep - 1) % ${#cells[@]} ))
    for (( j = 0; j < ${#cells[@]}; j++ )); do
      local c=${cells[$(( (k + j) % ${#cells[@]} ))]}
      log "scn rep $rep: ${c%%:*} ${c##*:}"
      scn_cell "$rep" "${c%%:*}" "${c##*:}" || { log "  failed"; printf '%s\tscn\t%s\t\t\t%s\tERROR\n' "$rep" "${c/:/_}" "$(date +%s)" >> "$OUT/runs.tsv"; }
    done
  done
}

# ---- final -----------------------------------------------------------------------------------------------------
fq() { # name -> the query text (params: tenant, hour/day bounds)
  local w_t="tenant_id = '$TENANT' AND occurred_at >= '$HOUR_FROM' AND occurred_at < '$END_TS'"
  local w_d="occurred_at >= '$DAY_FROM' AND occurred_at < '$END_TS'"
  case $1 in
    tenant_hour)        echo "SELECT toStartOfMinute(occurred_at) AS m, count() AS n FROM $DB.big WHERE $w_t GROUP BY m ORDER BY m" ;;
    tenant_hour_final)  echo "SELECT toStartOfMinute(occurred_at) AS m, count() AS n FROM $DB.big FINAL WHERE $w_t GROUP BY m ORDER BY m" ;;
    day_count)          echo "SELECT count() FROM $DB.big WHERE $w_d" ;;
    day_count_final)    echo "SELECT count() FROM $DB.big FINAL WHERE $w_d" ;;
    day_uniq)           echo "SELECT uniqExact(tenant_id, event_id) FROM $DB.big WHERE $w_d" ;;
    day_limit_by)       echo "SELECT count() FROM (SELECT 1 FROM $DB.big WHERE $w_d ORDER BY inserted_at DESC LIMIT 1 BY tenant_id, type, occurred_at, event_id)" ;;
  esac
}
FQS="tenant_hour tenant_hour_final day_count day_count_final day_uniq day_limit_by"

final_queries() { # rep state
  local q i prefix
  for q in $FQS; do
    for (( i = 0; i < WARMUP; i++ )); do chq -q "$(fq "$q") SETTINGS use_query_cache = 0" > /dev/null; done
    prefix="w8-final-$1-$2-$q-$(date +%s)"
    for (( i = 0; i < WARM; i++ )); do chq --query_id "$prefix-$i" -q "$(fq "$q") SETTINGS use_query_cache = 0" > /dev/null; done
    echo "$prefix" >> "$OUT/.final_prefixes"
  done
  chq -q "SYSTEM FLUSH LOGS"
  for q in $FQS; do
    prefix=$(grep -- "-$1-$2-$q-" "$OUT/.final_prefixes" | tail -1)
    chq -q "SELECT '$1', '$2', '$q', count(), quantileExact(0.5)(query_duration_ms), quantileExact(0.95)(query_duration_ms),
                   quantileExact(0.5)(read_rows), quantileExact(0.5)(read_bytes), quantileExact(0.5)(memory_usage), any(result_rows)
            FROM system.query_log WHERE type = 'QueryFinish' AND event_date >= yesterday() AND startsWith(query_id, '$prefix-') FORMAT TSV" >> "$OUT/final.tsv"
  done
  # the answers themselves (does FINAL hide the duplicates?)
  printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$(chq -q "$(fq day_count)")" "$(chq -q "$(fq day_count_final)")" "$(chq -q "$(fq day_uniq)")" "$(chq -q "SELECT count() FROM system.parts WHERE active AND database = '$DB' AND table = 'big'")" >> "$OUT/final_answers.tsv"
}

wait_merges() {
  local waited=0 quiet=0
  while [ "$waited" -lt "$MERGE_WAIT_S" ]; do
    if [ "$(chq -q "SELECT count() FROM system.merges WHERE database = '$DB' AND table = 'big'")" = 0 ]; then quiet=$(( quiet + 1 )); [ "$quiet" -ge 2 ] && return 0; else quiet=0; fi
    sleep 2; waited=$(( waited + 2 ))
  done
  return 1
}

phase_final() {
  [ -f "$OUT/final.tsv" ] || printf 'rep\tstate\tquery\tn\tp50_ms\tp95_ms\tread_rows\tread_bytes\tmemory_bytes\tresult_rows\n' > "$OUT/final.tsv"
  [ -f "$OUT/final_answers.tsv" ] || printf 'rep\tstate\tday_count\tday_count_final\tday_distinct\tactive_parts\n' > "$OUT/final_answers.tsv"
  [ -f "$OUT/final_tables.tsv" ] || printf 'rep\tbase_rows\tdup_rows\tload_s\tmerge_wait_s\tdup_load_s\toptimize_s\tparts_unmerged\tparts_merged\n' > "$OUT/final_tables.tsv"
  local rep t0 t1 t2 t3 t4 t5 pu pm st
  for (( rep = 1; rep <= REPS; rep++ )); do
    log "final rep $rep: load $N_BIG rows"
    st=OK; t0=$(date +%s)
    chq --multiquery <<SQL || { log "  create failed"; continue; }
DROP TABLE IF EXISTS $DB.big;
CREATE TABLE $DB.big AS $DB.tmpl_rmt;
SQL
    chq -q "INSERT INTO $DB.big ($COLS) SELECT $ROW_BIG FROM numbers($N_BIG) SETTINGS max_insert_block_size = 2000000, min_insert_block_size_rows = 2000000, max_partitions_per_insert_block = 100"
    t1=$(date +%s); wait_merges || st=MERGES_RUNNING; t2=$(date +%s)
    # duplicates: DUP_PCT % of the same rows again (newer inserted_at), with merges stopped so they stay visible
    chq -q "SYSTEM STOP MERGES $DB.big"
    chq -q "INSERT INTO $DB.big ($COLS) SELECT $ROW_BIG FROM numbers($N_BIG) WHERE cityHash64(number, 11) % 100 < $DUP_PCT SETTINGS max_insert_block_size = 2000000, min_insert_block_size_rows = 2000000, max_partitions_per_insert_block = 100"
    t3=$(date +%s)
    pu=$(chq -q "SELECT count() FROM system.parts WHERE active AND database = '$DB' AND table = 'big'")
    log "  unmerged ($pu parts): queries"
    final_queries "$rep" unmerged
    chq -q "SYSTEM START MERGES $DB.big"
    log "  OPTIMIZE FINAL"
    t4=$(date +%s); chq -q "OPTIMIZE TABLE $DB.big FINAL" || st=OPTIMIZE_FAILED; t5=$(date +%s)
    pm=$(chq -q "SELECT count() FROM system.parts WHERE active AND database = '$DB' AND table = 'big'")
    log "  merged ($pm parts): queries"
    final_queries "$rep" merged
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$rep" "$N_BIG" "$(chq -q "SELECT count() FROM numbers($N_BIG) WHERE cityHash64(number, 11) % 100 < $DUP_PCT")" "$(( t1 - t0 ))" "$(( t2 - t1 ))" "$(( t3 - t2 ))" "$(( t5 - t4 ))" "$pu" "$pm" >> "$OUT/final_tables.tsv"
    printf '%s\tfinal\tbig\t%s\t%s\t%s\t%s\n' "$rep" "$t0" "$t3" "$(date +%s)" "$st" >> "$OUT/runs.tsv"
    [ "$CH_KEEP" = 1 ] || chq -q "DROP TABLE IF EXISTS $DB.big"
  done
  rm -f "$OUT/.final_prefixes"
}

# ---- main ------------------------------------------------------------------------------------------------------
plan
if [ "$DRY_RUN" = 1 ]; then
  log "DRY_RUN=1: nothing was created, loaded or measured"
  exit 0
fi
preflight
mkdir -p "$OUT"
record_env
[ -f "$OUT/runs.tsv" ] || printf 'rep\tphase\tcell\tstart_epoch\tloaded_epoch\tend_epoch\tstatus\n' > "$OUT/runs.tsv"
status=0
if has_phase scn || has_phase final; then
  chq --multiquery <<SQL
CREATE DATABASE IF NOT EXISTS $DB;
DROP TABLE IF EXISTS $DB.tmpl_rmt;
CREATE TABLE $DB.tmpl_rmt (
  tenant_id LowCardinality(String), event_id UUID, type LowCardinality(String),
  occurred_at DateTime64(3, 'UTC'), received_at DateTime64(3, 'UTC'), inserted_at DateTime64(3, 'UTC') DEFAULT now64(3),
  schema_version UInt16, value Float64, has_value UInt8, source LowCardinality(Nullable(String)),
  payload String CODEC(ZSTD(3)), kafka_partition UInt16, kafka_offset UInt64
) ENGINE = ReplacingMergeTree(inserted_at) PARTITION BY toYYYYMMDD(occurred_at) ORDER BY (tenant_id, type, occurred_at, event_id)
SETTINGS non_replicated_deduplication_window = 1000;
SQL
fi
has_phase scn && { phase_scn || status=1; }
has_phase final && { phase_final || status=1; }
if has_phase proc; then
  if [ "$SKIP_BUILD" != 1 ]; then
    log "build: processor, sink-clickhouse and the suite's packages"
    pnpm --filter @eventpulse/clickhouse --filter @eventpulse/windowing --filter @eventpulse/agg-queries build >/dev/null
    pnpm --filter @eventpulse/sink-clickhouse --filter @eventpulse/processor build >/dev/null
  fi
  [ "$SKIP_MIGRATE" = 1 ] || make -s migrate-test ch-migrate-test >/dev/null
  pnpm --filter @eventpulse/stream-tests exec vitest run --config ./vitest.config.w8.ts || status=$?
fi

log "done: $OUT"
for f in scn.tsv final.tsv final_answers.tsv final_tables.tsv summary.tsv; do
  [ -f "$OUT/$f" ] || continue
  log "$f"
  python3 loadtests/k6/analyze.py table "$OUT/$f" 2>/dev/null | cut -c1-220 || column -t -s $'\t' "$OUT/$f" | cut -c1-220
done
log "charts: make w8-chart NAME=$RESULTS_NAME"
exit $status
