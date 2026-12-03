#!/usr/bin/env bash
# W1 Postgres vs ClickHouse at scale: one command for the whole experiment.
#
# For every size in SIZES (rows in total, grown in place: 1M, then +9M, then +90M, then +200M):
#   1. load   ClickHouse generates the new rows (clickhouse/generator/generate.sql) into eventpulse_w1.events_raw;
#             the SAME rows are copied into Postgres (pg-bench, table events), one day at a time, ordered by
#             occurred_at (roughly the order real ingestion wrote them). Postgres' indexes are dropped before and
#             rebuilt after the copy, then VACUUM ANALYZE. ClickHouse: wait until its background merges stop.
#   2. sizes  rows and disk use of both tables (tools/w1-bench sizes)
#   3. run    the four query pairs of sql/, warm and cold, both engines (tools/w1-bench run)
#
# Usage (from the repo root or from this folder):
#   DRY_RUN=1 ./run.sh                                       the plan, disk and time estimate; changes nothing
#   SIZES=1M WARM=5 COLD=1 RESULTS_NAME=w1-trial ./run.sh    plumbing trial (never quoted as a result)
#   ./run.sh                                                 the full experiment
#
# Env (defaults in brackets):
#   SIZES [1M 10M 100M 300M]   totals; K/M suffix. A size smaller than what is loaded is an error (make w1-drop)
#   RESULTS_NAME [w1-<date>]   results go to results/$RESULTS_NAME/
#   WARMUP [3] WARM [20]       untimed warm-up runs, then timed warm runs, per query and engine
#   COLD [3]                   timed cold runs per query and engine (0 = no cold runs, no sudo)
#   COLD_OS_CACHE [1]          1 = cold runs also drop the OS page cache (sudo). 0 = only restart the engine
#                              (plumbing trials; such cold numbers are not "cold" and are never quoted)
#   SWAP_RESET [1]             1 = before each size's measurements, move everything in swap back to memory
#                              (sudo swapoff -a && sudo swapon -a), so the queries never wait for swap-ins of pages
#                              a load pushed out. Every measure window records the host's swap-ins / -outs in
#                              runs.tsv; any swapping marks it SWAPPED (a discard criterion)
#   SWAPPINESS [1]             vm.swappiness for the whole run (sudo sysctl -w), restored on exit, Ctrl+C included.
#                              The default 60 lets the kernel swap idle memory out early, before memory is short
#                              (W1's second run: 5 MB of desktop memory swapped out during the 1M measurements).
#                              1 = swap only under real shortage. Empty = leave it as it is
#   MAX_SECONDS [300]          an engine stops its warm runs of one query after this much time (min 5 runs)
#   TENANT [bench_0]           the heaviest tenant of the generator (about 10 % of all rows)
#   MIN_FREE_MEM_GB [8]        refuse to start below this much available memory (stop the pipeline first)
#   PG_BYTES_PER_ROW [220] CH_BYTES_PER_ROW [60] DISK_MARGIN_GB [15]   disk guard: a size is SKIPPED when
#                              free disk < new rows x (pg + ch bytes per row) + margin
#   MERGE_WAIT_S [1800]        longest wait for ClickHouse merges after a load
#   DRY_RUN [0]
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../../.." && pwd)
cd "$REPO"

SIZES=${SIZES:-1M 10M 100M 300M}
RESULTS_NAME=${RESULTS_NAME:-w1-$(date +%Y%m%d-%H%M)}
WARMUP=${WARMUP:-3}
WARM=${WARM:-20}
COLD=${COLD:-3}
export COLD_OS_CACHE=${COLD_OS_CACHE:-1}   # exported: cold.sh reads it
SWAP_RESET=${SWAP_RESET:-1}
SWAPPINESS=${SWAPPINESS-1}   # "-" not ":-": SWAPPINESS= (empty) means "leave it alone"
MAX_SECONDS=${MAX_SECONDS:-300}
TENANT=${TENANT:-bench_0}
MIN_FREE_MEM_GB=${MIN_FREE_MEM_GB:-8}
PG_BYTES_PER_ROW=${PG_BYTES_PER_ROW:-220}
CH_BYTES_PER_ROW=${CH_BYTES_PER_ROW:-60}
DISK_MARGIN_GB=${DISK_MARGIN_GB:-15}
MERGE_WAIT_S=${MERGE_WAIT_S:-1800}
DRY_RUN=${DRY_RUN:-0}

OUT="$HERE/results/$RESULTS_NAME"
CH_DB=eventpulse_w1
# COMPOSE_IGNORE_ORPHANS: the monitoring containers belong to the same project but not to this file (see the
# comment at the top of docker-compose.runtime.yml); without it compose warns about them as "orphans"
export COMPOSE_IGNORE_ORPHANS=true
COMPOSE="docker compose -f infra/compose/docker-compose.runtime.yml --profile w1"
BENCH="node --env-file-if-exists=infra/compose/.env tools/w1-bench/src/cli.ts"
DAY0=2026-10-29   # the generator's 30 days: [2026-10-29, 2026-11-28) UTC

log() { printf '[w1 %(%H:%M:%S)T] %s\n' -1 "$*"; }
die() { log "ERROR: $*"; exit 1; }

# clickhouse-client / psql inside their containers, with the users and passwords the containers already have
chq() { docker exec -i ep-clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" "$@"' sh "$@"; }
# PGTZ=UTC: ClickHouse's TSV timestamps have no zone (they are UTC); without it psql would read them in the
# container's zone. ON_ERROR_STOP: a failed statement fails the script instead of being printed and skipped.
pgq() { docker exec -i -e PGTZ=UTC ep-pg-bench sh -c 'psql -X -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d w1 "$@"' sh "$@"; }

# "10M" -> 10000000
rows_of() {
  local s=$1
  case "$s" in
    *K) echo $(( ${s%K} * 1000 )) ;;
    *M) echo $(( ${s%M} * 1000000 )) ;;
    *[0-9]) echo "$s" ;;
    *) die "bad size $s (use e.g. 1M, 500K, 1000000)" ;;
  esac
}
free_disk_bytes() { df --output=avail -B1 /var/lib/docker 2>/dev/null | tail -1 || df --output=avail -B1 / | tail -1; }
avail_mem_gb() { awk '/MemAvailable/ { printf "%d", $2 / 1048576 }' /proc/meminfo; }

# ---- plan ------------------------------------------------------------------------------------------------------
plan() {
  local prev=0 total_s=0 need n add s
  log "W1 plan: sizes [$SIZES], tenant $TENANT, warm-up $WARMUP, warm $WARM, cold $COLD per query and engine"
  log "results: $OUT"
  for s in $SIZES; do
    n=$(rows_of "$s"); add=$(( n - prev )); prev=$n
    need=$(( add * (PG_BYTES_PER_ROW + CH_BYTES_PER_ROW) ))
    # rough time: ClickHouse generates ~2M rows/s; the Postgres copy + index build + vacuum ~100k rows/s on 4 cores;
    # queries: 4 pairs x (warm + cold runs), the cold ones dominated by the restarts (~10 s each)
    local t=$(( add / 2000000 + add / 100000 + 4 * 2 * (COLD + 1) * 10 + 4 * 60 ))
    # from 100M on, Postgres' Q2 and Q3 take seconds per run: their warm runs hit MAX_SECONDS
    [ "$n" -ge 50000000 ] && t=$(( t + 2 * MAX_SECONDS + 4 * COLD * 30 ))
    total_s=$(( total_s + t ))
    log "  $s: +$add rows, about $(( need / 1000000000 )) GB more disk, about $(( t / 60 )) min"
  done
  log "total: about $(( total_s / 60 )) min (the 300M level and Postgres' Q3 dominate; an estimate, not a promise)"
}

# ---- preflight -------------------------------------------------------------------------------------------------
preflight() {
  command -v docker >/dev/null || die "docker missing"
  docker exec ep-clickhouse true 2>/dev/null || die "ep-clickhouse is not running: make ch-up"
  local mem; mem=$(avail_mem_gb)
  if docker ps --format '{{.Names}}' | grep -q '^ep-kafka1$'; then
    log "note: Kafka is running. W1 needs the memory: make down && make kafka-down && make test-infra-down"
  fi
  [ "$mem" -ge "$MIN_FREE_MEM_GB" ] || die "only ${mem} GB available (need $MIN_FREE_MEM_GB: two 6 GB databases). Stop the pipeline first: make down && make kafka-down && make test-infra-down"
  curl -fsS -o /dev/null localhost:9090/-/ready || log "note: Prometheus is not ready, the dashboard will have no data (make monitoring-up)"
  if [ "$COLD" -gt 0 ]; then
    [ -x "$HERE/cold.sh" ] || die "cold.sh is not executable: chmod +x $HERE/cold.sh"
  fi
  if { [ "$COLD" -gt 0 ] && [ "$COLD_OS_CACHE" = 1 ]; } || [ "$SWAP_RESET" = 1 ] || [ -n "$SWAPPINESS" ]; then
    log "cold runs (drop the OS page cache), the swap reset and vm.swappiness need root. sudo asks for YOUR password now (once):"
    sudo -v || die "sudo refused; run with COLD=0 SWAP_RESET=0 SWAPPINESS= to skip what needs it"
    # keep the sudo ticket fresh for the whole run (it expires after ~15 min by default); stops when run.sh ends
    ( while kill -0 $$ 2>/dev/null; do sudo -n -v 2>/dev/null; sleep 50; done ) &
    SUDO_KEEPALIVE=$!
  fi
  if [ -n "$SWAPPINESS" ]; then
    ORIG_SWAPPINESS=$(cat /proc/sys/vm/swappiness)
    sudo -n sysctl -q -w vm.swappiness="$SWAPPINESS" || die "could not set vm.swappiness"
    log "vm.swappiness $ORIG_SWAPPINESS -> $SWAPPINESS for this run (restored on exit)"
  fi
  log "starting pg-bench (Postgres for W1, same CPU / memory limits as ClickHouse)"
  # --force-recreate: a stopped pg-bench from before a reboot or an `infra-down` still points at the old,
  # deleted Docker network and cannot start ("network ... not found"). Recreating the container is cheap; the data
  # lives in the volume eventpulse-w1-pg-data and is kept.
  $COMPOSE up -d --force-recreate pg-bench >/dev/null
  for _ in $(seq 1 120); do
    docker exec ep-pg-bench sh -c 'pg_isready -q -U "$POSTGRES_USER" -d w1' && break
    sleep 1
  done
  docker exec ep-pg-bench sh -c 'pg_isready -q -U "$POSTGRES_USER" -d w1' || die "pg-bench did not become ready"
  # both engines must be unable to swap (memswap_limit = mem_limit in docker-compose.runtime.yml). A ClickHouse
  # container created before that setting still allows swap: `make ch-up` recreates it with the new limits.
  local c
  for c in ep-clickhouse ep-pg-bench; do
    [ "$(docker inspect -f '{{.HostConfig.MemorySwap}}' "$c")" = "$(docker inspect -f '{{.HostConfig.Memory}}' "$c")" ] \
      || die "$c may swap (memory+swap > memory): recreate it with make ch-up / make w1-up"
  done
}

cleanup() {
  # restore the kernel setting first, while the sudo ticket is still kept fresh
  if [ -n "${ORIG_SWAPPINESS:-}" ]; then
    sudo -n sysctl -q -w vm.swappiness="$ORIG_SWAPPINESS" && log "vm.swappiness restored to $ORIG_SWAPPINESS" \
      || log "WARNING could not restore vm.swappiness: run sudo sysctl -w vm.swappiness=$ORIG_SWAPPINESS"
  fi
  [ -n "${SUDO_KEEPALIVE:-}" ] && kill "$SUDO_KEEPALIVE" 2>/dev/null || true
}
trap cleanup EXIT

# ---- schema ----------------------------------------------------------------------------------------------------
schema() {
  # ClickHouse: the production table's exact definition (columns, codecs, sorting key, partitioning, the bloom
  # filter index), but in its own database: no Path A views fire on insert, no row policy, nothing shared with
  # the pipeline's data
  chq -q "CREATE DATABASE IF NOT EXISTS $CH_DB"
  chq -q "CREATE TABLE IF NOT EXISTS $CH_DB.events_raw AS eventpulse.events_raw"
  # Postgres: the Stage 1-3 events table as db/migrations left it (0002 + 0005): same columns, same primary key
  # and index (created after the load, see load_pg)
  pgq <<'SQL'
CREATE TABLE IF NOT EXISTS events (
  event_id       uuid        NOT NULL,
  tenant_id      text        NOT NULL,
  type           text        NOT NULL,
  occurred_at    timestamptz NOT NULL,
  received_at    timestamptz NOT NULL DEFAULT now(),
  schema_version int         NOT NULL DEFAULT 1,
  payload        jsonb       NOT NULL,
  stored_at      timestamptz NOT NULL DEFAULT now(),
  content_hash   bytea
);
SQL
}

# ---- load ------------------------------------------------------------------------------------------------------
load_size() {
  local label=$1 target=$2 have add t0 d day
  have=$(chq -q "SELECT count() FROM $CH_DB.events_raw")
  add=$(( target - have ))
  [ "$add" -ge 0 ] || die "$CH_DB already has $have rows, more than $label: make w1-drop, or start SIZES higher"
  if [ "$add" -eq 0 ]; then log "$label: already loaded"; return 0; fi

  # new rows are recognised by inserted_at (DEFAULT now64(3)): everything inserted from t0 on
  t0=$(chq -q "SELECT toString(now64(3))")
  log "$label: ClickHouse generates $add rows"
  local s=$SECONDS
  # `|| return 1` on every step: this function is called as `load_size ... || st=FAILED`, and bash switches
  # `set -e` off inside a function called that way, so without it a failed step is printed and then ignored
  chq --database "$CH_DB" --param_n="$add" < clickhouse/generator/generate.sql || return 1
  echo -e "$label\tch_generate\t$(( SECONDS - s ))" >> "$OUT/load.tsv"

  log "$label: copying the same rows into Postgres, day by day (indexes dropped first: building them once at the end is much faster than updating them row by row)"
  pgq -c "ALTER TABLE events DROP CONSTRAINT IF EXISTS events_pkey" -c "DROP INDEX IF EXISTS events_tenant_time_idx" || return 1
  s=$SECONDS
  for d in $(seq 0 29); do
    day=$(date -u -d "$DAY0 + $d day" +%F)
    # TSV from ClickHouse is the text format COPY reads by default (tab separated, \N for NULL, backslash escapes)
    chq -q "SELECT event_id, tenant_id, type, occurred_at, received_at, schema_version, payload
            FROM $CH_DB.events_raw
            WHERE inserted_at >= toDateTime64('$t0', 3, 'UTC') AND toDate(occurred_at) = '$day'
            ORDER BY occurred_at
            FORMAT TSV" \
      | pgq -c "COPY events (event_id, tenant_id, type, occurred_at, received_at, schema_version, payload) FROM STDIN" \
      || return 1
    printf '.'
  done
  echo
  echo -e "$label\tpg_copy\t$(( SECONDS - s ))" >> "$OUT/load.tsv"

  log "$label: Postgres primary key, index, VACUUM ANALYZE"
  s=$SECONDS
  pgq -c "ALTER TABLE events ADD PRIMARY KEY (tenant_id, event_id)" || return 1
  pgq -c "CREATE INDEX events_tenant_time_idx ON events (tenant_id, occurred_at)" || return 1
  echo -e "$label\tpg_index\t$(( SECONDS - s ))" >> "$OUT/load.tsv"
  s=$SECONDS
  # VACUUM sets the visibility map (index-only scans need it) and ANALYZE the planner statistics: what autovacuum
  # would do on its own some time after a load. CHECKPOINT writes the dirty pages so the queries do not pay for it.
  local tv; tv=$(pgq -At -c "SELECT now()")
  pgq -c "VACUUM (ANALYZE) events" -c "CHECKPOINT" || return 1
  # Check that the vacuum really happened: both indexes exist, this VACUUM is recorded, and the visibility map says
  # (almost) every page is all-visible (relallvisible / relpages). Without that, index-only scans must visit the
  # heap for every row (W1's first runs: VACUUM failed at 100M+ and Q1 did 40k heap fetches at 300M).
  local check
  check=$(pgq -At -F ' ' -c "SELECT (SELECT count(*) FROM pg_index WHERE indrelid = 'events'::regclass),
      (SELECT coalesce(last_vacuum >= '$tv', false) FROM pg_stat_user_tables WHERE relname = 'events'),
      (SELECT round(relallvisible::numeric / greatest(relpages, 1), 4) FROM pg_class WHERE relname = 'events')")
  log "$label: Postgres indexes / vacuumed / all-visible share: $check"
  read -r nidx vacuumed visible <<<"$check"
  [ "$nidx" = 2 ] && [ "$vacuumed" = t ] && awk -v v="$visible" 'BEGIN { exit !(v >= 0.99) }' \
    || { log "$label: Postgres is not indexed and vacuumed as planned"; return 1; }
  echo -e "$label\tpg_vacuum\t$(( SECONDS - s ))" >> "$OUT/load.tsv"

  log "$label: waiting for ClickHouse merges to settle (at most ${MERGE_WAIT_S} s)"
  s=$SECONDS
  local quiet=0
  while [ $(( SECONDS - s )) -lt "$MERGE_WAIT_S" ]; do
    if [ "$(chq -q "SELECT count() FROM system.merges WHERE database = '$CH_DB'")" = 0 ]; then
      quiet=$(( quiet + 1 )); [ "$quiet" -ge 3 ] && break
    else
      quiet=0
    fi
    sleep 10
  done
  echo -e "$label\tch_merge_wait\t$(( SECONDS - s ))" >> "$OUT/load.tsv"
  log "$label: ClickHouse has $(chq -q "SELECT count() FROM system.parts WHERE active AND database = '$CH_DB' AND table = 'events_raw'") active parts"
}

# ---- swap -----------------------------------------------------------------------------------------------------
# pswpin / pswpout in /proc/vmstat: pages swapped in / out since boot (cumulative: take the difference)
swap_pages() { awk '/^pswpin / {i=$2} /^pswpout / {o=$2} END {print i, o}' /proc/vmstat; }

swap_reset() {
  local used avail
  used=$(awk '/SwapTotal/ {t=$2} /SwapFree/ {f=$2} END {print int((t-f)/1024)}' /proc/meminfo)   # MiB
  avail=$(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo)
  if [ "$used" -eq 0 ]; then log "swap is empty"; return 0; fi
  # swapoff reads every swapped page back into memory: only safe with room to spare (2 GiB margin)
  if [ $(( used + 2048 )) -gt "$avail" ]; then
    log "swap reset SKIPPED: ${used} MiB in swap, only ${avail} MiB available"; return 0
  fi
  log "moving ${used} MiB from swap back to memory (swapoff -a, then swapon -a)"
  sudo -n swapoff -a && sudo -n swapon -a || log "swap reset FAILED (measuring anyway; runs.tsv shows any swapping)"
}

# ---- environment record ----------------------------------------------------------------------------------------
record_env() {
  {
    echo "date: $(date -Is)"
    echo "git: $(git rev-parse --short HEAD) ($(git status --porcelain | wc -l) uncommitted paths)"
    echo "kernel: $(uname -r)  cpus: $(nproc)  memory: $(awk '/MemTotal/ { printf "%.1f GiB", $2 / 1048576 }' /proc/meminfo)"
    echo "swap: $(awk '/SwapTotal/ {t=$2} /SwapFree/ {f=$2} END {printf "%.1f GiB total, %.1f GiB used", t/1048576, (t-f)/1048576}' /proc/meminfo), swappiness $(cat /proc/sys/vm/swappiness)"
    echo "disk free: $(( $(free_disk_bytes) / 1000000000 )) GB"
    echo "settings: SIZES=[$SIZES] WARMUP=$WARMUP WARM=$WARM COLD=$COLD COLD_OS_CACHE=$COLD_OS_CACHE MAX_SECONDS=$MAX_SECONDS TENANT=$TENANT"
    echo "clickhouse: $(chq -q 'SELECT version()')"
    echo "postgres: $(pgq -At -c 'SHOW server_version')"
    for c in ep-clickhouse ep-pg-bench; do
      echo "$c limits: $(docker inspect -f 'cpus={{.HostConfig.NanoCpus}} cpuset={{.HostConfig.CpusetCpus}} memory={{.HostConfig.Memory}} memory+swap={{.HostConfig.MemorySwap}}' "$c")"
    done
    echo "postgres settings:"
    pgq -At -F '=' -c "SELECT name, current_setting(name) FROM pg_settings WHERE name IN ('shared_buffers','effective_cache_size','work_mem','max_parallel_workers_per_gather','random_page_cost','jit','effective_io_concurrency') ORDER BY name" | sed 's/^/  /'
    echo "clickhouse settings:"
    chq -q "SELECT name || '=' || value FROM system.settings WHERE name IN ('max_threads','max_memory_usage','use_uncompressed_cache','use_query_cache') ORDER BY name" | sed 's/^/  /'
  } > "$OUT/env.txt"
}

# ---- main ------------------------------------------------------------------------------------------------------
if [ "$DRY_RUN" = 1 ]; then
  plan
  log "free disk now: $(( $(free_disk_bytes) / 1000000000 )) GB, available memory: $(avail_mem_gb) GB"
  log "DRY_RUN=1: nothing was started, loaded or measured"
  exit 0
fi

mkdir -p "$OUT"
[ -f "$OUT/runs.tsv" ] || echo -e "size\tphase\tstart_epoch\tend_epoch\tstatus\tswap_in_pages\tswap_out_pages" > "$OUT/runs.tsv"
[ -f "$OUT/load.tsv" ] || echo -e "size\tstep\tseconds" > "$OUT/load.tsv"
plan
preflight
schema
record_env

status_all=0
for s in $SIZES; do
  n=$(rows_of "$s")
  have=$(chq -q "SELECT count() FROM $CH_DB.events_raw")
  need=$(( (n - have) * (PG_BYTES_PER_ROW + CH_BYTES_PER_ROW) + DISK_MARGIN_GB * 1000000000 ))
  if [ "$n" -gt "$have" ] && [ "$(free_disk_bytes)" -lt "$need" ]; then
    log "$s: SKIPPED, needs about $(( need / 1000000000 )) GB free disk, only $(( $(free_disk_bytes) / 1000000000 )) GB"
    echo -e "$s\tload\t$(date +%s)\t$(date +%s)\tSKIPPED_DISK" >> "$OUT/runs.tsv"
    continue
  fi

  start=$(date +%s); st=OK
  load_size "$s" "$n" || st=FAILED
  echo -e "$s\tload\t$start\t$(date +%s)\t$st" >> "$OUT/runs.tsv"
  [ "$st" = OK ] || { status_all=1; log "$s: load FAILED, stopping (later sizes build on this one)"; break; }

  [ "$SWAP_RESET" = 1 ] && swap_reset
  start=$(date +%s); st=OK
  read -r sin0 sout0 < <(swap_pages)
  $BENCH sizes --size "$s" --out "$OUT" || st=FAILED
  # a failed measurement is recorded and the next size still runs
  $BENCH run --size "$s" --out "$OUT" --tenant "$TENANT" --warmup "$WARMUP" --warm "$WARM" --cold "$COLD" \
    --max-seconds "$MAX_SECONDS" --cold-cmd "$HERE/cold.sh" || st=FAILED
  read -r sin1 sout1 < <(swap_pages)
  # any page swapped in or out while the queries ran = the pre-run discard criterion (Explanation.md, Method)
  if [ "$st" = OK ] && [ $(( sin1 - sin0 + sout1 - sout0 )) -gt 0 ]; then
    st=SWAPPED; log "$s: WARNING the host swapped during the measurements (in $(( sin1 - sin0 )), out $(( sout1 - sout0 )) pages)"
  fi
  echo -e "$s\tmeasure\t$start\t$(date +%s)\t$st\t$(( sin1 - sin0 ))\t$(( sout1 - sout0 ))" >> "$OUT/runs.tsv"
  [ "$st" = OK ] || status_all=1
done

log "done: $OUT"
column -t -s $'\t' "$OUT/summary.tsv" 2>/dev/null | cut -c1-200 || true
log "charts: make w1-chart NAME=$RESULTS_NAME"
exit $status_all
