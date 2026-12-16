#!/usr/bin/env bash
# W2 Crash the processor mid-window: one command for the whole experiment.
#
# Every run builds the Stage 4 pipeline on throw-away topics (1 source partition), streams RATE events/s for
# DURATION_S seconds through the real processor and sink-clickhouse, and (except the baseline) kills the processor
# once in the middle, restarts it, and checks Path B (agg_* FINAL) against the run that never crashed.
#
#   baseline   no crash, CHECKPOINT_INTERVAL_MS = INTERVAL_MS. The reference, the checkpoint cost, and a determinism
#              check between the repeats
#   point      one crash point of the checkpoint protocol, armed at CRASH_AT x DURATION_S (POST /debug/faults): the
#              next time the processor reaches that step it SIGKILLs itself. CHECKPOINT_INTERVAL_MS = INTERVAL_MS
#   sweep      a plain SIGKILL at a seeded random moment in 40..60 % of the stream, for every interval in INTERVALS:
#              the checkpoint cost before the crash against the replay work after it
#
# The harness is tests/stream/bench/w2.bench.ts (started through vitest.config.w2.ts, which only lends it the
# stream suite's helpers and settings). It runs against the TEST databases of the e2e suite (ClickHouse
# eventpulse_test, the Postgres test database of services/sink-clickhouse/.env.test), never the live pipeline's.
#
# Usage (from the repo root or from this folder):
#   DRY_RUN=1 ./run.sh                                                  the plan and the time estimate; changes nothing
#   REPS=1 PHASES="baseline sweep" INTERVALS=5000 RESULTS_NAME=w2-trial ./run.sh     plumbing trial (never quoted)
#   ./run.sh                                                            the full experiment
#
# Env (defaults in brackets):
#   RESULTS_NAME [w2-<date>]   results go to results/$RESULTS_NAME/
#   REPS [3]                   repeats of every cell; each repeat starts with a baseline, the rest is rotated
#   PHASES [baseline point sweep]
#   RATE [2000] DURATION_S [60]   events/s and seconds of the stream (RATE x DURATION_S events in each run)
#   SPAN_S [3600]              event time covered by the stream (60x faster than the wall clock by default)
#   LATE_N [200]               events ~44 min late (beyond the 2 min lateness) at 75 % of the stream: side output
#   CRASH_AT [0.5]             when the point runs arm their crash point (fraction of DURATION_S)
#   INTERVAL_MS [5000]         CHECKPOINT_INTERVAL_MS of the baseline and point runs (the processor's default)
#   INTERVALS [500 2000 5000 15000]   the sweep
#   POINTS [all six processor:* points, without the prefix]
#   SESSION_TIMEOUT_MS [10000] the processor's consumer session timeout: how long the group waits for the dead member
#   METRICS_PORT [8042]        the processor's port; Prometheus scrapes 8040-8042 (job eventpulse-processor)
#   HIT_TIMEOUT_MS [40000]     a point not reached within this after arming is recorded NOT_HIT (and killed)
#   GAP_S [5]                  pause between runs
#   SEED [2]                   the stream and the sweep's kill moments
#   SKIP_BUILD [0] SKIP_MIGRATE [0]   1 = do not rebuild the services / not re-apply the test migrations
#   DRY_RUN [0]
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../../.." && pwd)
cd "$REPO"

RESULTS_NAME=${RESULTS_NAME:-w2-$(date +%Y%m%d-%H%M)}
export REPS=${REPS:-3}
export PHASES=${PHASES:-baseline point sweep}
export RATE=${RATE:-2000}
export DURATION_S=${DURATION_S:-60}
export SPAN_S=${SPAN_S:-3600}
export LATE_N=${LATE_N:-200}
export CRASH_AT=${CRASH_AT:-0.5}
export INTERVAL_MS=${INTERVAL_MS:-5000}
export INTERVALS=${INTERVALS:-500 2000 5000 15000}
export POINTS=${POINTS:-after-update before-checkpoint during-checkpoint after-checkpoint-before-emit after-emit-before-checkpoint after-side-output-before-checkpoint}
export SESSION_TIMEOUT_MS=${SESSION_TIMEOUT_MS:-10000}
export METRICS_PORT=${METRICS_PORT:-8042}
export HIT_TIMEOUT_MS=${HIT_TIMEOUT_MS:-40000}
export GAP_S=${GAP_S:-5}
export SEED=${SEED:-2}
SKIP_BUILD=${SKIP_BUILD:-0}
SKIP_MIGRATE=${SKIP_MIGRATE:-0}
DRY_RUN=${DRY_RUN:-0}

OUT="$HERE/results/$RESULTS_NAME"
export W2_OUT="$OUT"

log() { printf '[w2 %(%H:%M:%S)T] %s\n' -1 "$*"; }
die() { log "ERROR: $*"; exit 1; }

count_words() { set -- $1; echo $#; }

plan() {
  local per=0 runs secs
  [[ " $PHASES " == *" baseline "* ]] && per=$((per + 1))
  [[ " $PHASES " == *" point "* ]] && per=$((per + $(count_words "$POINTS")))
  [[ " $PHASES " == *" sweep "* ]] && per=$((per + $(count_words "$INTERVALS")))
  runs=$((per * REPS))
  # per run: pipeline setup ~10 s + the stream + restart/settle/read-back ~20 s + GAP_S
  secs=$((runs * (DURATION_S + 30 + GAP_S)))
  log "plan: $REPS repeat(s) x $per cell(s) = $runs runs, ~$((secs / 60)) min"
  log "  phases: $PHASES"
  log "  stream: $RATE events/s x ${DURATION_S}s = $((RATE * DURATION_S)) events over ${SPAN_S}s of event time, +$LATE_N late; 1 source partition"
  log "  baseline/point: CHECKPOINT_INTERVAL_MS=$INTERVAL_MS, points armed at $CRASH_AT x ${DURATION_S}s: $POINTS"
  log "  sweep: SIGKILL at 40..60 %, CHECKPOINT_INTERVAL_MS in: $INTERVALS"
  log "  processor on :$METRICS_PORT, session timeout ${SESSION_TIMEOUT_MS} ms; results -> $OUT"
}

preflight() {
  local c
  for c in ep-kafka1 ep-schema-registry ep-clickhouse ep-postgres; do
    [ "$(docker inspect -f '{{.State.Running}}' "$c" 2>/dev/null)" = true ] || die "container $c is not running (make up)"
  done
  [ "$(docker inspect -f '{{.State.Running}}' ep-prometheus 2>/dev/null)" = true ] || log "WARNING: ep-prometheus is not running: the dashboard will be empty (summary.tsv is still complete)"
  if ss -ltn "sport = :$METRICS_PORT" | grep -q LISTEN; then
    die "port $METRICS_PORT is in use (a processor of the live pipeline?). Stop it or set METRICS_PORT to another of 8040-8042"
  fi
  [ -f services/sink-clickhouse/.env.test ] || die "services/sink-clickhouse/.env.test is missing (copy .env.test.example)"
  local avail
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
    echo "REPS=$REPS PHASES=\"$PHASES\" RATE=$RATE DURATION_S=$DURATION_S SPAN_S=$SPAN_S LATE_N=$LATE_N CRASH_AT=$CRASH_AT"
    echo "INTERVAL_MS=$INTERVAL_MS INTERVALS=\"$INTERVALS\" SESSION_TIMEOUT_MS=$SESSION_TIMEOUT_MS METRICS_PORT=$METRICS_PORT SEED=$SEED"
    echo "POINTS=\"$POINTS\""
    echo "processor env (bench): EARLY_EMIT=true EARLY_EMIT_INTERVAL_MS=1000 TIMER_TICK_MS=200 LAG_POLL_MS=1000, rest = defaults"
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
pnpm --filter @eventpulse/stream-tests exec vitest run --config ./vitest.config.w2.ts || status=$?

log "done: $OUT"
python3 loadtests/k6/analyze.py table "$OUT/summary.tsv" 2>/dev/null | cut -c1-220 || column -t -s $'\t' "$OUT/summary.tsv" | cut -c1-220
log "charts: make w2-chart NAME=$RESULTS_NAME"
exit $status
