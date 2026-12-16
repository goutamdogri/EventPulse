#!/usr/bin/env bash
# W6 Tiny inserts and too many parts: one command for the whole experiment.
#
# Every run writes into its own table of the TEST database (w6_<run>_<id>, CREATE TABLE ... AS events_raw), dropped
# at the end. Two kinds of runs:
#
#   sink   the real sink-clickhouse (role raw) reads a throw-away 3-partition topic filled with RATE events/s for
#          STREAM_S s and writes into the run's table. SINK_CELLS are "<rows>@<ms>[a]": CH_BATCH_MAX_ROWS,
#          CH_FLUSH_INTERVAL_MS, a = CH_ASYNC_INSERT=true. After the stream the sink gets TAIL_S s, then it stops
#   burst  no sink: BURST_CELLS "<conc>[a]" concurrent clients insert one row per INSERT as fast as they can for
#          BURST_S s (a = async_insert=1, wait_for_async_insert=1): the probe towards ClickHouse's part limits
#
# Every second the bench samples the table's active parts, running merges and the sink's metrics (samples.tsv); every
# PROBE_S s it times a dashboard-like query on the table. The harness is tests/stream/bench/w6.bench.ts (through
# vitest.config.w6.ts, which only lends it the stream suite's helpers and settings).
#
# Usage (from the repo root or from this folder):
#   DRY_RUN=1 ./run.sh                                                         the plan and the time estimate; changes nothing
#   REPS=1 SINK_CELLS="100@30000 10k@1000" BURST_CELLS="8" RESULTS_NAME=w6-trial ./run.sh   plumbing trial (never quoted)
#   ./run.sh                                                                   the full experiment
#
# Env (defaults in brackets):
#   RESULTS_NAME [w6-<date>]   results go to results/$RESULTS_NAME/
#   REPS [3]                   repeats; the order of the cells is rotated by one per repeat
#   PHASES [sink burst]
#   sink:  SINK_CELLS [1@30000 100@30000 1k@30000 10k@30000 100k@30000 100k@100 10k@1000 100k@5000 1@1000a]
#          RATE [2000]  STREAM_S [120]  TAIL_S [30]  SINK_METRICS_PORT [8032] (Prometheus scrapes 8030-8032)
#   burst: BURST_CELLS [1 8 32 32a]  BURST_S [60]
#   PROBE_S [5]  GAP_S [5]  SEED [6]
#   SKIP_BUILD [0] SKIP_MIGRATE [0]   1 = do not rebuild the sink / not re-apply the test migrations
#   DRY_RUN [0]
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../../.." && pwd)
cd "$REPO"

RESULTS_NAME=${RESULTS_NAME:-w6-$(date +%Y%m%d-%H%M)}
export REPS=${REPS:-3}
export PHASES=${PHASES:-sink burst}
export SINK_CELLS=${SINK_CELLS:-1@30000 100@30000 1k@30000 10k@30000 100k@30000 100k@100 10k@1000 100k@5000 1@1000a}
export BURST_CELLS=${BURST_CELLS:-1 8 32 32a}
export RATE=${RATE:-2000}
export STREAM_S=${STREAM_S:-120}
export TAIL_S=${TAIL_S:-30}
export BURST_S=${BURST_S:-60}
export PROBE_S=${PROBE_S:-5}
export SINK_METRICS_PORT=${SINK_METRICS_PORT:-8032}
export GAP_S=${GAP_S:-5}
export SEED=${SEED:-6}
SKIP_BUILD=${SKIP_BUILD:-0}
SKIP_MIGRATE=${SKIP_MIGRATE:-0}
DRY_RUN=${DRY_RUN:-0}

OUT="$HERE/results/$RESULTS_NAME"
export W6_OUT="$OUT"

log() { printf '[w6 %(%H:%M:%S)T] %s\n' -1 "$*"; }
die() { log "ERROR: $*"; exit 1; }
count_words() { set -- $1; echo $#; }
has_phase() { [[ " $PHASES " == *" $1 "* ]]; }

plan() {
  local sink=0 burst=0 secs
  has_phase sink && sink=$(count_words "$SINK_CELLS")
  has_phase burst && burst=$(count_words "$BURST_CELLS")
  # per run: setup ~10 s + the stream / burst + the tail + measuring ~10 s + GAP_S
  secs=$(( REPS * (sink * (STREAM_S + TAIL_S + 20 + GAP_S) + burst * (BURST_S + 10 + 15 + GAP_S)) ))
  log "plan: $REPS repeat(s) x ($sink sink + $burst burst) cells = $(( (sink + burst) * REPS )) runs, ~$((secs / 60)) min"
  log "  sink: [$SINK_CELLS] (rows@flush_ms, a = async insert), $RATE events/s over 3 partitions for ${STREAM_S}s + ${TAIL_S}s; sink on :$SINK_METRICS_PORT"
  log "  burst: [$BURST_CELLS] concurrent 1-row inserts (a = async insert) for ${BURST_S}s"
  log "  results -> $OUT"
}

preflight() {
  local c avail
  for c in ep-kafka1 ep-schema-registry ep-clickhouse ep-postgres; do
    [ "$(docker inspect -f '{{.State.Running}}' "$c" 2>/dev/null)" = true ] || die "container $c is not running (make up)"
  done
  [ "$(docker inspect -f '{{.State.Running}}' ep-prometheus 2>/dev/null)" = true ] || log "WARNING: ep-prometheus is not running: the dashboard will be empty (summary.tsv is still complete)"
  if has_phase sink && ss -ltn "sport = :$SINK_METRICS_PORT" | grep -q LISTEN; then
    die "port $SINK_METRICS_PORT is in use (a sink of the live pipeline?). Stop it or set SINK_METRICS_PORT to another of 8030-8032"
  fi
  [ -f services/sink-clickhouse/.env.test ] || die "services/sink-clickhouse/.env.test is missing (copy .env.test.example)"
  avail=$(awk '/MemAvailable/ {printf "%d", $2 / 1048576}' /proc/meminfo)
  [ "$avail" -ge 3 ] || die "only ${avail} GB of memory available (need 3)"
}

build() {
  [ "$SKIP_BUILD" = 1 ] && { log "SKIP_BUILD=1: using the current dist/ of the sink"; return; }
  log "build: sink-clickhouse and the suite's packages"
  pnpm --filter @eventpulse/clickhouse --filter @eventpulse/windowing --filter @eventpulse/agg-queries build >/dev/null
  pnpm --filter @eventpulse/sink-clickhouse build >/dev/null
}

migrate() {
  [ "$SKIP_MIGRATE" = 1 ] && return
  log "migrations of the test databases (idempotent)"
  make -s migrate-test ch-migrate-test >/dev/null
}

record_env() {
  {
    echo "date: $(date -Iseconds)"
    echo "git: $(git rev-parse --short HEAD)$(git diff --quiet || echo ' (dirty)')"
    echo "kernel: $(uname -r)  cpus: $(nproc)  memory: $(awk '/MemTotal/ {printf "%.1f GiB", $2 / 1048576}' /proc/meminfo)"
    echo "node: $(node --version)"
    echo "clickhouse: $(docker exec ep-clickhouse clickhouse-client -q 'SELECT version()' 2>/dev/null || echo '?')  limits: $(docker inspect -f 'cpus={{.HostConfig.NanoCpus}} mem={{.HostConfig.Memory}}' ep-clickhouse)"
    echo "REPS=$REPS PHASES=\"$PHASES\" SEED=$SEED PROBE_S=$PROBE_S"
    echo "sink: SINK_CELLS=\"$SINK_CELLS\" RATE=$RATE STREAM_S=$STREAM_S TAIL_S=$TAIL_S (rest of the sink = defaults: CH_MAX_BUFFERED_ROWS = 4 x rows, CONSUMER_PARTITIONS_CONCURRENTLY=6, CH_DEDUP_TOKEN=true)"
    echo "burst: BURST_CELLS=\"$BURST_CELLS\" BURST_S=$BURST_S"
    echo "ClickHouse thresholds and async settings: ch_settings.tsv"
    echo "containers:"
    docker ps --format '  {{.Names}} {{.Image}}' | grep -E 'kafka1|clickhouse|postgres$|schema-registry' || true
  } > "$OUT/env.txt"
}

# ---- main ------------------------------------------------------------------------------------------------------
plan
if [ "$DRY_RUN" = 1 ]; then
  log "DRY_RUN=1: nothing was built, started or measured"
  exit 0
fi

preflight
mkdir -p "$OUT"
build
migrate
record_env

status=0
pnpm --filter @eventpulse/stream-tests exec vitest run --config ./vitest.config.w6.ts || status=$?

log "done: $OUT"
python3 loadtests/k6/analyze.py table "$OUT/summary.tsv" 2>/dev/null | cut -c1-220 || column -t -s $'\t' "$OUT/summary.tsv" | cut -c1-220
log "charts: make w6-chart NAME=$RESULTS_NAME"
exit $status
