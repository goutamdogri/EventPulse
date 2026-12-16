#!/usr/bin/env bash
# W9 ClickHouse slow or down: one command for the whole experiment.
#
# The harness is tests/stream/bench/w9.bench.ts (through vitest.config.w9.ts). Every run is a full Stage 4 pipeline on
# throw-away topics whose sink writes to ClickHouse through Toxiproxy (proxy "ch", :18123). A paced producer sends
# RATE events/s straight to Kafka for WARM_S + FAULT_S + POST_S seconds, and one fault is on for FAULT_S seconds:
#   none     baseline
#   slow     Toxiproxy latency toxic: SLOW_MS on every ClickHouse response
#   bw       Toxiproxy bandwidth toxic: BW_KBPS KB/s for the data the sink sends
#   cut      the proxy disabled: connection refused
#   ackloss  Toxiproxy timeout toxic on responses: the insert is written, its answer never arrives (retry, same token)
#   cpu      docker update --cpus CPU_LIMIT ep-clickhouse (restored afterwards)
#   kill     bandwidth toxic for KILL_LEAD_S (inserts mid-transfer), docker kill -s KILL ep-clickhouse, docker start
#            when the fault ends
# Per run: lag, retries, token hits, readiness, time to the first insert after the fault, drain time, ingest (producer)
# and processor rates, then the stored data: missing / duplicated Kafka offsets, reference vs Path A vs Path B.
#
# Usage (from the repo root or from this folder):
#   DRY_RUN=1 ./run.sh                                                    the plan; changes nothing
#   REPS=1 FAULTS="none cut" FAULT_S=30 POST_S=30 RESULTS_NAME=w9-trial ./run.sh   plumbing trial (never quoted)
#   ./run.sh                                                              the full experiment
#
# Env (defaults in brackets):
#   RESULTS_NAME [w9-<date>]  REPS [3]  FAULTS [none slow bw cut ackloss cpu kill]
#   RATE [2000]  PARTITIONS [3]  WARM_S [20]  FAULT_S [60]  POST_S [60]
#   SLOW_MS [2000]  BW_KBPS [100]  CPU_LIMIT [0.2]  KILL_LEAD_S [5]  DRAIN_TIMEOUT_S [600]
#   SINK_METRICS_PORT [8032]  METRICS_PORT [8042]  SKIP_BUILD [0]  SKIP_MIGRATE [0]  DRY_RUN [0]
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../../.." && pwd)
cd "$REPO"

RESULTS_NAME=${RESULTS_NAME:-w9-$(date +%Y%m%d-%H%M)}
export REPS=${REPS:-3}
export FAULTS=${FAULTS:-none slow bw cut ackloss cpu kill}
export RATE=${RATE:-2000}
export PARTITIONS=${PARTITIONS:-3}
export WARM_S=${WARM_S:-20}
export FAULT_S=${FAULT_S:-60}
export POST_S=${POST_S:-60}
export SLOW_MS=${SLOW_MS:-2000}
export BW_KBPS=${BW_KBPS:-100}
export CPU_LIMIT=${CPU_LIMIT:-0.2}
export KILL_LEAD_S=${KILL_LEAD_S:-5}
export DRAIN_TIMEOUT_S=${DRAIN_TIMEOUT_S:-600}
export SINK_METRICS_PORT=${SINK_METRICS_PORT:-8032}
export METRICS_PORT=${METRICS_PORT:-8042}
export TOXI_URL=${TOXI_URL:-http://localhost:8474}
SKIP_BUILD=${SKIP_BUILD:-0}
SKIP_MIGRATE=${SKIP_MIGRATE:-0}
DRY_RUN=${DRY_RUN:-0}

OUT="$HERE/results/$RESULTS_NAME"
export W9_OUT="$OUT"
CH=ep-clickhouse

log() { printf '[w9 %(%H:%M:%S)T] %s\n' -1 "$*"; }
die() { log "ERROR: $*"; exit 1; }
count_words() { set -- $1; echo $#; }
chq() { docker exec -i $CH sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" "$@"' sh "$@"; }

plan() {
  local nf runs per
  nf=$(count_words "$FAULTS"); runs=$(( nf * REPS ))
  per=$(( WARM_S + FAULT_S + POST_S + 45 ))
  log "plan: faults [$FAULTS] x $REPS repeat(s) = $runs runs, order rotated per repeat; results -> $OUT"
  log "  per run: $WARM_S s warm + $FAULT_S s fault + $POST_S s after, $RATE events/s on $PARTITIONS partitions ($(( RATE * (WARM_S + FAULT_S + POST_S) )) events), then drain and checks"
  log "  slow=${SLOW_MS} ms latency, bw=${BW_KBPS} KB/s, cpu=--cpus $CPU_LIMIT, kill after ${KILL_LEAD_S} s of bw; sink :$SINK_METRICS_PORT, processor :$METRICS_PORT"
  log "  ~$(( runs * per / 60 )) min"
  [[ " $FAULTS " == *" kill "* ]] && log "  NOTE: 'kill' kills and restarts the shared container $CH ($REPS time(s)); 'cpu' changes its CPU limit and restores it"
  return 0
}

running() { [ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" = true ]; }

preflight() {
  local c
  for c in $CH ep-kafka1 ep-schema-registry ep-postgres ep-toxiproxy; do
    running "$c" || die "container $c is not running (make up; make test-infra-up)"
  done
  running ep-prometheus || log "WARNING: ep-prometheus is not running: the dashboard will be empty (the TSV files are still complete)"
  curl -sf "$TOXI_URL/proxies/ch" >/dev/null || die "Toxiproxy has no proxy \"ch\" (make toxiproxy)"
  for c in "$SINK_METRICS_PORT" "$METRICS_PORT"; do
    ss -ltn "sport = :$c" | grep -q LISTEN && die "port $c is in use (a sink or processor of the live pipeline?)"
  done
  [ -f services/sink-clickhouse/.env.test ] || die "services/sink-clickhouse/.env.test is missing (copy .env.test.example)"
  return 0
}

# The container's own CPU limit, restored after the cpu fault and on exit
CH_NANO=0
restore() {
  curl -sf -X DELETE "$TOXI_URL/proxies/ch/toxics/w9_slow" >/dev/null 2>&1 || true
  curl -sf -X DELETE "$TOXI_URL/proxies/ch/toxics/w9_bw" >/dev/null 2>&1 || true
  curl -sf -X DELETE "$TOXI_URL/proxies/ch/toxics/w9_ackloss" >/dev/null 2>&1 || true
  curl -sf -X POST "$TOXI_URL/proxies/ch" -H 'Content-Type: application/json' -d '{"enabled":true}' >/dev/null 2>&1 || true
  [ -n "${CH_CPUS_RESTORE:-}" ] && docker update --cpus "$CH_CPUS_RESTORE" $CH >/dev/null 2>&1 || true
  running $CH || { log "starting $CH again"; docker start $CH >/dev/null || true; }
}

record_env() {
  {
    echo "date: $(date -Iseconds)"
    echo "git: $(git rev-parse --short HEAD)$(git diff --quiet || echo ' (dirty)')"
    echo "kernel: $(uname -r)  cpus: $(nproc)  memory: $(awk '/MemTotal/ {printf "%.1f GiB", $2 / 1048576}' /proc/meminfo)"
    echo "node: $(node --version)"
    echo "clickhouse: $(chq -q 'SELECT version()')  limits: $(docker inspect -f 'cpus={{.HostConfig.NanoCpus}} mem={{.HostConfig.Memory}}' $CH)"
    echo "toxiproxy: $(curl -sf "$TOXI_URL/version" || echo '?')  proxy ch: $(curl -sf "$TOXI_URL/proxies/ch" | tr -d '\n' | cut -c1-200)"
    echo "REPS=$REPS FAULTS=\"$FAULTS\" RATE=$RATE PARTITIONS=$PARTITIONS WARM_S=$WARM_S FAULT_S=$FAULT_S POST_S=$POST_S"
    echo "SLOW_MS=$SLOW_MS BW_KBPS=$BW_KBPS CPU_LIMIT=$CPU_LIMIT KILL_LEAD_S=$KILL_LEAD_S CH_CPUS_RESTORE=$CH_CPUS_RESTORE"
    echo "sink: CLICKHOUSE_URL=http://localhost:18123 CH_BATCH_MAX_ROWS=10000 CH_FLUSH_INTERVAL_MS=1000 (retry, timeout and health knobs: defaults below unless set)"
    for k in CH_RETRY_BASE_MS CH_RETRY_MAX_MS CH_UNHEALTHY_AFTER_MS CLICKHOUSE_REQUEST_TIMEOUT_MS CH_MAX_BUFFERED_ROWS; do echo "  $k=${!k:-default}"; done
    chq -q "SELECT name || '=' || value FROM system.settings WHERE name IN ('insert_deduplicate','max_insert_block_size','fsync_metadata') ORDER BY name" | sed 's/^/  /'
    chq -q "SELECT name || '=' || value FROM system.merge_tree_settings WHERE name IN ('non_replicated_deduplication_window','fsync_after_insert','fsync_part_directory') ORDER BY name" | sed 's/^/  /'
  } > "$OUT/env.txt"
}

# ---- main ------------------------------------------------------------------------------------------------------
plan
if [ "$DRY_RUN" = 1 ]; then
  log "DRY_RUN=1: nothing was started, changed or measured"
  exit 0
fi
preflight
CH_NANO=$(docker inspect -f '{{.HostConfig.NanoCpus}}' $CH)
if [ "$CH_NANO" != 0 ]; then export CH_CPUS_RESTORE=$(awk -v n="$CH_NANO" 'BEGIN { printf "%g", n / 1e9 }'); else export CH_CPUS_RESTORE=; fi
trap restore EXIT
mkdir -p "$OUT"
record_env
if [ "$SKIP_BUILD" != 1 ]; then
  log "build: processor, sink-clickhouse and the suite's packages"
  pnpm --filter @eventpulse/clickhouse --filter @eventpulse/windowing --filter @eventpulse/agg-queries build >/dev/null
  pnpm --filter @eventpulse/sink-clickhouse --filter @eventpulse/processor build >/dev/null
fi
[ "$SKIP_MIGRATE" = 1 ] || make -s migrate-test ch-migrate-test >/dev/null
status=0
pnpm --filter @eventpulse/stream-tests exec vitest run --config ./vitest.config.w9.ts || status=$?

log "done: $OUT"
python3 loadtests/k6/analyze.py table "$OUT/summary.tsv" 2>/dev/null | cut -c1-220 || column -t -s $'\t' "$OUT/summary.tsv" | cut -c1-220
log "charts: make w9-chart NAME=$RESULTS_NAME"
exit $status
