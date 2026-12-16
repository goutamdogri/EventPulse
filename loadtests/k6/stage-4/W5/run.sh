#!/usr/bin/env bash
# W5 Cardinality explosion: one command for the whole experiment. Two halves:
#
#   proc   the processor. Every run builds the Stage 4 pipeline on throw-away topics (1 source partition) and one
#          tenant sends RATE events/s whose type is drawn from a pool of <card> types, for DURATION_S s, event time
#          SPEED x the wall clock. LEVELS: "<card>" (the default key bound, 1M) or "<card>/<bound>"
#          (PROCESSOR_MAX_KEYS_PER_PARTITION=<bound>). The bench samples the processor every second (samples.tsv):
#          state entries and bytes, memory, emitted records, checkpoint size and time, key-bound rejections, lag.
#          Harness: tests/stream/bench/w5.bench.ts (through vitest.config.w5.ts). Uses the e2e TEST databases.
#   ch     ClickHouse (ch.sh). Tables of CH_ROWS rows with CH_CARDS distinct types, in CH_VARIANTS: lc (type
#          LowCardinality, events_raw's sort key), str (type String), hourkey (String, the hour before the type in
#          the sort key). Insert cost, merges, sizes, then four queries timed from system.query_log.
#          Database eventpulse_w5 (one table at a time, dropped after its measurements).
#
# Usage (from the repo root or from this folder):
#   DRY_RUN=1 ./run.sh                                                         the plan and the time estimate; changes nothing
#   REPS=1 LEVELS="10k 1M" CH_REPS=1 CH_CARDS="20 10M" CH_VARIANTS="lc str" RESULTS_NAME=w5-trial ./run.sh   plumbing trial (never quoted)
#   ./run.sh                                                                   the full experiment
#
# Env (defaults in brackets):
#   RESULTS_NAME [w5-<date>]   results go to results/$RESULTS_NAME/
#   PHASES [proc ch]
#   proc:  REPS [3]  LEVELS [100 10k 30k 1M 1M/5M]  RATE [5000]  SPEED [6]  DURATION_S [120]  DRAIN_TIMEOUT_S [600]
#          METRICS_PORT [8042] (Prometheus scrapes 8040-8042, job eventpulse-processor)  GAP_S [5]  SEED [5]
#   ch:    CH_REPS [3]  CH_ROWS [10M]  CH_CARDS [20 100k 10M]  CH_VARIANTS [lc str hourkey]  CH_TENANTS [1]  WARMUP [2]  WARM [10]
#          MERGE_WAIT_S [600]  CH_KEEP [0]
#   MIN_FREE_MEM_GB [6]        refuse to start below this much available memory (the 1M/5M level holds GBs)
#   SKIP_BUILD [0] SKIP_MIGRATE [0]   1 = do not rebuild the services / not re-apply the test migrations
#   DRY_RUN [0]
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../../.." && pwd)
cd "$REPO"

RESULTS_NAME=${RESULTS_NAME:-w5-$(date +%Y%m%d-%H%M)}
PHASES=${PHASES:-proc ch}
export REPS=${REPS:-3}
export LEVELS=${LEVELS:-100 10k 30k 1M 1M/5M}
export RATE=${RATE:-5000}
export SPEED=${SPEED:-6}
export DURATION_S=${DURATION_S:-120}
export DRAIN_TIMEOUT_S=${DRAIN_TIMEOUT_S:-600}
export METRICS_PORT=${METRICS_PORT:-8042}
export GAP_S=${GAP_S:-5}
export SEED=${SEED:-5}
export CH_REPS=${CH_REPS:-3}
export CH_ROWS=${CH_ROWS:-10M}
export CH_CARDS=${CH_CARDS:-20 100k 10M}
export CH_VARIANTS=${CH_VARIANTS:-lc str hourkey}
export WARMUP=${WARMUP:-2}
export WARM=${WARM:-10}
export MERGE_WAIT_S=${MERGE_WAIT_S:-600}
export CH_TENANTS=${CH_TENANTS:-1}
export CH_KEEP=${CH_KEEP:-0}
MIN_FREE_MEM_GB=${MIN_FREE_MEM_GB:-6}
SKIP_BUILD=${SKIP_BUILD:-0}
SKIP_MIGRATE=${SKIP_MIGRATE:-0}
DRY_RUN=${DRY_RUN:-0}

OUT="$HERE/results/$RESULTS_NAME"
export W5_OUT="$OUT"

log() { printf '[w5 %(%H:%M:%S)T] %s\n' -1 "$*"; }
die() { log "ERROR: $*"; exit 1; }
count_words() { set -- $1; echo $#; }
has_phase() { [[ " $PHASES " == *" $1 "* ]]; }

plan() {
  log "plan: phases [$PHASES]; results -> $OUT"
  if has_phase proc; then
    local n runs secs
    n=$(count_words "$LEVELS"); runs=$(( n * REPS ))
    # per run: setup ~10 s + the stream + drain / settle / totals ~40 s (more for the big levels) + GAP_S
    secs=$(( runs * (DURATION_S + 50 + GAP_S) ))
    log "  proc: $REPS repeat(s) x levels [$LEVELS] = $runs runs, ~$((secs / 60)) min (+ drain of the big levels)"
    log "        $RATE events/s for ${DURATION_S}s, 1 tenant, 1 partition, event time ${SPEED}x; processor on :$METRICS_PORT"
  fi
  has_phase ch && DRY_RUN=1 "$HERE/ch.sh" | sed 's/^/  /'
  return 0
}

preflight() {
  local c avail
  for c in ep-kafka1 ep-schema-registry ep-clickhouse ep-postgres; do
    [ "$(docker inspect -f '{{.State.Running}}' "$c" 2>/dev/null)" = true ] || die "container $c is not running (make up)"
  done
  [ "$(docker inspect -f '{{.State.Running}}' ep-prometheus 2>/dev/null)" = true ] || log "WARNING: ep-prometheus is not running: the dashboard will be empty (the TSV files are still complete)"
  if has_phase proc && ss -ltn "sport = :$METRICS_PORT" | grep -q LISTEN; then
    die "port $METRICS_PORT is in use (a processor of the live pipeline?). Stop it or set METRICS_PORT to another of 8040-8042"
  fi
  [ -f services/sink-clickhouse/.env.test ] || die "services/sink-clickhouse/.env.test is missing (copy .env.test.example)"
  avail=$(awk '/MemAvailable/ {printf "%d", $2 / 1048576}' /proc/meminfo)
  [ "$avail" -ge "$MIN_FREE_MEM_GB" ] || die "only ${avail} GB of memory available (need $MIN_FREE_MEM_GB)"
}

build() {
  [ "$SKIP_BUILD" = 1 ] && { log "SKIP_BUILD=1: using the current dist/ of the services"; return; }
  has_phase proc || return 0
  log "build: processor, sink-clickhouse and the suite's packages"
  pnpm --filter @eventpulse/clickhouse --filter @eventpulse/windowing --filter @eventpulse/agg-queries build >/dev/null
  pnpm --filter @eventpulse/sink-clickhouse --filter @eventpulse/processor build >/dev/null
}

migrate() {
  [ "$SKIP_MIGRATE" = 1 ] && return
  has_phase proc || return 0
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
    echo "PHASES=\"$PHASES\""
    echo "proc: REPS=$REPS LEVELS=\"$LEVELS\" RATE=$RATE SPEED=$SPEED DURATION_S=$DURATION_S SEED=$SEED"
    echo "processor env (bench): EARLY_EMIT=true EARLY_EMIT_INTERVAL_MS=1000 CHECKPOINT_INTERVAL_MS=5000 TIMER_TICK_MS=200 LAG_POLL_MS=1000 PROCESSOR_MAX_KEYS_PER_PARTITION=<level>, rest = defaults"
    echo "ch: CH_REPS=$CH_REPS CH_ROWS=$CH_ROWS CH_CARDS=\"$CH_CARDS\" CH_VARIANTS=\"$CH_VARIANTS\" CH_TENANTS=$CH_TENANTS WARMUP=$WARMUP WARM=$WARM"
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
if has_phase proc; then
  pnpm --filter @eventpulse/stream-tests exec vitest run --config ./vitest.config.w5.ts || status=$?
fi
if has_phase ch; then
  "$HERE/ch.sh" || status=$?
fi

log "done: $OUT"
for f in summary.tsv ch_tables.tsv ch_summary.tsv; do
  [ -f "$OUT/$f" ] || continue
  log "$f"
  python3 loadtests/k6/analyze.py table "$OUT/$f" 2>/dev/null | cut -c1-220 || column -t -s $'\t' "$OUT/$f" | cut -c1-220
done
log "charts: make w5-chart NAME=$RESULTS_NAME"
exit $status
