#!/usr/bin/env bash
# W4 Idle and skewed partitions: one command for the whole experiment.
#
# Every run builds the Stage 4 pipeline on throw-away topics with a 3-partition source topic and streams events whose
# event time runs SPEED x faster than the wall clock. Two kinds of runs:
#
#   idle   RATE events/s over the 3 partitions. At IDLE_AT s the bench stops sending to partition 2; at RESUME_AT s
#          partition 2 sends a backlog of BACKLOG_N events covering its silence, then live events again.
#          IDLE_VARIANTS: off (WATERMARK_IDLE_DETECTION=false: the silent partition freezes the watermark),
#          on30 (detection on, IDLE_TIMEOUT_MS=30000, the default), on5 (IDLE_TIMEOUT_MS=5000)
#   skew   events keyed by tenant like the API does, TENANTS tenants. uniform: every tenant the same share;
#          hot80: one tenant HOT_SHARE of the traffic. At each rate of SKEW_RATES
#
# The bench samples the processor every second (samples.tsv): watermarks, idle flag, open windows, state, memory,
# lag and busy time per partition. The harness is tests/stream/bench/w4.bench.ts (through vitest.config.w4.ts, which
# only lends it the stream suite's helpers and settings). It uses the TEST databases of the e2e suite.
#
# Usage (from the repo root or from this folder):
#   DRY_RUN=1 ./run.sh                                                   the plan and the time estimate; changes nothing
#   REPS=1 IDLE_VARIANTS=on5 SKEW_RATES=2000 SKEW_VARIANTS=hot80 RESULTS_NAME=w4-trial ./run.sh   plumbing trial (never quoted)
#   ./run.sh                                                             the full experiment
#
# Env (defaults in brackets):
#   RESULTS_NAME [w4-<date>]   results go to results/$RESULTS_NAME/
#   REPS [3]                   repeats; the order of the cells is rotated by one per repeat
#   PHASES [idle skew]
#   SPEED [60]                 event-time seconds per wall second
#   TYPES [25]                 event types (more keys = more windows per event-minute, so state growth is visible)
#   idle:  IDLE_VARIANTS [off on30 on5]  RATE [1500]  IDLE_DURATION_S [120]  IDLE_AT [30]  RESUME_AT [100]  BACKLOG_N [3000]
#   skew:  SKEW_VARIANTS [uniform hot80]  SKEW_RATES [2000 8000]  SKEW_DURATION_S [60]  TENANTS [20]  HOT_SHARE [0.8]
#   DRAIN_TIMEOUT_S [300]      longest wait for the processor to merge everything after the stream stops
#   METRICS_PORT [8042]        the processor's port; Prometheus scrapes 8040-8042 (job eventpulse-processor)
#   GAP_S [5]  SEED [4]
#   SKIP_BUILD [0] SKIP_MIGRATE [0]   1 = do not rebuild the services / not re-apply the test migrations
#   DRY_RUN [0]
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../../.." && pwd)
cd "$REPO"

RESULTS_NAME=${RESULTS_NAME:-w4-$(date +%Y%m%d-%H%M)}
export REPS=${REPS:-3}
export PHASES=${PHASES:-idle skew}
export SPEED=${SPEED:-60}
export TYPES=${TYPES:-25}
export IDLE_VARIANTS=${IDLE_VARIANTS:-off on30 on5}
export RATE=${RATE:-1500}
export IDLE_DURATION_S=${IDLE_DURATION_S:-120}
export IDLE_AT=${IDLE_AT:-30}
export RESUME_AT=${RESUME_AT:-100}
export BACKLOG_N=${BACKLOG_N:-3000}
export SKEW_VARIANTS=${SKEW_VARIANTS:-uniform hot80}
export SKEW_RATES=${SKEW_RATES:-2000 8000}
export SKEW_DURATION_S=${SKEW_DURATION_S:-60}
export TENANTS=${TENANTS:-20}
export HOT_SHARE=${HOT_SHARE:-0.8}
export DRAIN_TIMEOUT_S=${DRAIN_TIMEOUT_S:-300}
export METRICS_PORT=${METRICS_PORT:-8042}
export GAP_S=${GAP_S:-5}
export SEED=${SEED:-4}
SKIP_BUILD=${SKIP_BUILD:-0}
SKIP_MIGRATE=${SKIP_MIGRATE:-0}
DRY_RUN=${DRY_RUN:-0}

OUT="$HERE/results/$RESULTS_NAME"
export W4_OUT="$OUT"

log() { printf '[w4 %(%H:%M:%S)T] %s\n' -1 "$*"; }
die() { log "ERROR: $*"; exit 1; }
count_words() { set -- $1; echo $#; }

plan() {
  local idle=0 skew=0 runs secs
  [[ " $PHASES " == *" idle "* ]] && idle=$(count_words "$IDLE_VARIANTS")
  [[ " $PHASES " == *" skew "* ]] && skew=$(( $(count_words "$SKEW_VARIANTS") * $(count_words "$SKEW_RATES") ))
  runs=$(( (idle + skew) * REPS ))
  # per run: setup ~10 s + the stream + drain / settle / queries ~25 s + GAP_S (a lagging skew run drains longer)
  secs=$(( REPS * (idle * (IDLE_DURATION_S + 35 + GAP_S) + skew * (SKEW_DURATION_S + 35 + GAP_S)) ))
  log "plan: $REPS repeat(s) x ($idle idle + $skew skew) cells = $runs runs, ~$((secs / 60)) min (+ drain time of saturated skew runs)"
  log "  event time: ${SPEED}x the wall clock, $TYPES types, 3 source partitions"
  log "  idle: [$IDLE_VARIANTS] $RATE events/s for ${IDLE_DURATION_S}s; partition 2 silent ${IDLE_AT}s..${RESUME_AT}s, then a backlog of $BACKLOG_N"
  log "  skew: [$SKEW_VARIANTS] x [$SKEW_RATES] events/s for ${SKEW_DURATION_S}s, $TENANTS tenants keyed by tenant, hot share $HOT_SHARE"
  log "  processor on :$METRICS_PORT; results -> $OUT"
}

preflight() {
  local c avail
  for c in ep-kafka1 ep-schema-registry ep-clickhouse ep-postgres; do
    [ "$(docker inspect -f '{{.State.Running}}' "$c" 2>/dev/null)" = true ] || die "container $c is not running (make up)"
  done
  [ "$(docker inspect -f '{{.State.Running}}' ep-prometheus 2>/dev/null)" = true ] || log "WARNING: ep-prometheus is not running: the dashboard will be empty (summary.tsv is still complete)"
  # -l = listening sockets only; a busy port means a processor of the live pipeline (or another bench) is running
  if ss -ltn "sport = :$METRICS_PORT" | grep -q LISTEN; then
    die "port $METRICS_PORT is in use (a processor of the live pipeline?). Stop it or set METRICS_PORT to another of 8040-8042"
  fi
  [ -f services/sink-clickhouse/.env.test ] || die "services/sink-clickhouse/.env.test is missing (copy .env.test.example)"
  avail=$(awk '/MemAvailable/ {printf "%d", $2 / 1048576}' /proc/meminfo)
  [ "$avail" -ge 3 ] || die "only ${avail} GB of memory available (need 3)"
}

build() {
  [ "$SKIP_BUILD" = 1 ] && { log "SKIP_BUILD=1: using the current dist/ of the services"; return; }
  log "build: processor, sink-clickhouse and the suite's packages"
  pnpm --filter @eventpulse/clickhouse --filter @eventpulse/windowing --filter @eventpulse/agg-queries build >/dev/null
  pnpm --filter @eventpulse/sink-clickhouse --filter @eventpulse/processor build >/dev/null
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
    echo "REPS=$REPS PHASES=\"$PHASES\" SPEED=$SPEED TYPES=$TYPES SEED=$SEED"
    echo "idle: IDLE_VARIANTS=\"$IDLE_VARIANTS\" RATE=$RATE IDLE_DURATION_S=$IDLE_DURATION_S IDLE_AT=$IDLE_AT RESUME_AT=$RESUME_AT BACKLOG_N=$BACKLOG_N"
    echo "skew: SKEW_VARIANTS=\"$SKEW_VARIANTS\" SKEW_RATES=\"$SKEW_RATES\" SKEW_DURATION_S=$SKEW_DURATION_S TENANTS=$TENANTS HOT_SHARE=$HOT_SHARE"
    echo "processor env (bench): EARLY_EMIT=true EARLY_EMIT_INTERVAL_MS=1000 TIMER_TICK_MS=200 LAG_POLL_MS=1000, idle variant env, rest = defaults (OUT_OF_ORDERNESS_MS=10000 ALLOWED_LATENESS_MS=120000)"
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
pnpm --filter @eventpulse/stream-tests exec vitest run --config ./vitest.config.w4.ts || status=$?

log "done: $OUT"
python3 loadtests/k6/analyze.py table "$OUT/summary.tsv" 2>/dev/null | cut -c1-220 || column -t -s $'\t' "$OUT/summary.tsv" | cut -c1-220
log "charts: make w4-chart NAME=$RESULTS_NAME"
exit $status
