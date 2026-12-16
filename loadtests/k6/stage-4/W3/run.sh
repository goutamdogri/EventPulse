#!/usr/bin/env bash
# W3 Late events: one command for the whole experiment.
#
# Every run builds the Stage 4 pipeline on throw-away topics (1 source partition): Path A (ClickHouse views that add
# every row of events_raw), Path B (the processor + the replacing agg sink) and the side output (late topic ->
# late_events). It streams RATE on-time events/s for DURATION_S seconds, and between LATE_FROM and LATE_TO of the
# stream injects LATE_N events that are DELAY behind the stream's event time. One run per DELAY level per repeat;
# "0" is a control run without late events. After the end of input it compares Path A, Path B and the SQL reference
# window by window and reads the processor's late-event counters.
#
# The harness is tests/stream/bench/w3.bench.ts (started through vitest.config.w3.ts, which only lends it the stream
# suite's helpers and settings). It uses the TEST databases of the e2e suite, never the live pipeline's.
#
# Usage (from the repo root or from this folder):
#   DRY_RUN=1 ./run.sh                                             the plan and the time estimate; changes nothing
#   REPS=1 DELAYS="0 5m" RESULTS_NAME=w3-trial ./run.sh            plumbing trial (never quoted)
#   ./run.sh                                                       the full experiment
#
# Env (defaults in brackets):
#   RESULTS_NAME [w3-<date>]   results go to results/$RESULTS_NAME/
#   REPS [3]                   repeats; the order of the delays is rotated by one per repeat
#   DELAYS [0 5s 1m 5m 1h]     how far behind the stream's event time the late events are (0 = no late events)
#   RATE [1000] DURATION_S [120]   on-time events/s and seconds of stream (RATE x DURATION_S events per run)
#   SPAN_S [7200]              event time the stream covers (2 h in 2 min: 60x the wall clock). Must exceed the
#                              largest delay, so that a 1 h late event lands where the stream already was
#   LATE_N [300]               late events per run
#   LATE_FROM [0.625] LATE_TO [0.917]   the part of the stream where they are injected (75 s .. 110 s by default:
#                              event time 01:15 .. 01:50)
#   METRICS_PORT [8042]        the processor's port; Prometheus scrapes 8040-8042 (job eventpulse-processor)
#   GAP_S [5]                  pause between runs
#   SEED [3]
#   SKIP_BUILD [0] SKIP_MIGRATE [0]   1 = do not rebuild the services / not re-apply the test migrations
#   DRY_RUN [0]
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../../.." && pwd)
cd "$REPO"

RESULTS_NAME=${RESULTS_NAME:-w3-$(date +%Y%m%d-%H%M)}
export REPS=${REPS:-3}
export DELAYS=${DELAYS:-0 5s 1m 5m 1h}
export RATE=${RATE:-1000}
export DURATION_S=${DURATION_S:-120}
export SPAN_S=${SPAN_S:-7200}
export LATE_N=${LATE_N:-300}
export LATE_FROM=${LATE_FROM:-0.625}
export LATE_TO=${LATE_TO:-0.917}
export METRICS_PORT=${METRICS_PORT:-8042}
export GAP_S=${GAP_S:-5}
export SEED=${SEED:-3}
SKIP_BUILD=${SKIP_BUILD:-0}
SKIP_MIGRATE=${SKIP_MIGRATE:-0}
DRY_RUN=${DRY_RUN:-0}

OUT="$HERE/results/$RESULTS_NAME"
export W3_OUT="$OUT"

log() { printf '[w3 %(%H:%M:%S)T] %s\n' -1 "$*"; }
die() { log "ERROR: $*"; exit 1; }
count_words() { set -- $1; echo $#; }

plan() {
  local runs secs
  runs=$((REPS * $(count_words "$DELAYS")))
  # per run: pipeline setup ~10 s + the stream + settle / late sink / comparisons ~20 s + GAP_S
  secs=$((runs * (DURATION_S + 30 + GAP_S)))
  log "plan: $REPS repeat(s) x delays [$DELAYS] = $runs runs, ~$((secs / 60)) min"
  log "  stream: $RATE events/s x ${DURATION_S}s = $((RATE * DURATION_S)) on-time events over ${SPAN_S}s of event time; 1 source partition"
  log "  late: $LATE_N events per run, injected between $LATE_FROM and $LATE_TO of the stream"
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
    echo "REPS=$REPS DELAYS=\"$DELAYS\" RATE=$RATE DURATION_S=$DURATION_S SPAN_S=$SPAN_S LATE_N=$LATE_N LATE_FROM=$LATE_FROM LATE_TO=$LATE_TO SEED=$SEED"
    echo "processor env (bench): EARLY_EMIT=true EARLY_EMIT_INTERVAL_MS=1000 TIMER_TICK_MS=200 LAG_POLL_MS=1000, rest = defaults (OUT_OF_ORDERNESS_MS=10000 ALLOWED_LATENESS_MS=120000)"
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
pnpm --filter @eventpulse/stream-tests exec vitest run --config ./vitest.config.w3.ts || status=$?

log "done: $OUT"
python3 loadtests/k6/analyze.py table "$OUT/summary.tsv" 2>/dev/null | cut -c1-220 || column -t -s $'\t' "$OUT/summary.tsv" | cut -c1-220
log "charts: make w3-chart NAME=$RESULTS_NAME"
exit $status
