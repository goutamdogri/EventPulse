#!/usr/bin/env bash
# W12 Backfill and reprocessing: one command for the whole experiment.
#
# The harness is tests/stream/bench/w12.bench.ts (through vitest.config.w12.ts). Per repeat, a fresh Stage 4 pipeline:
# one day of events (DAY_EVENTS) for one tenant, settled; an "additive" design next to Path B (a SummingMergeTree fed
# by a materialized view on agg_1m: every emitted row is ADDED); live traffic (LIVE_RATE events/s) for a second tenant;
# then two replays of the day while the live traffic continues:
#   backfill  tools/processor-reset backfill of the day: a temporary processor (scraped on BACKFILL_PORT) re-publishes
#             the day's windows with the same keys and versions -> Path B replaced (identical), the additive table doubled
#   raw       a second raw sink reads the topic again from the start with another batch size -> events_raw stores the
#             day twice (FINAL hides it), Path A's views count it twice, Path B is untouched
# Per repeat: equality checks, time to reprocess, and the live tenant's processor lag, CPU and Path B freshness before
# and during each replay.
#
# Usage (from the repo root or from this folder):
#   DRY_RUN=1 ./run.sh                                            the plan; changes nothing
#   REPS=1 DAY_EVENTS=20000 BASE_S=15 RESULTS_NAME=w12-trial ./run.sh   plumbing trial (never quoted)
#   ./run.sh                                                      the full experiment
#
# Env (defaults in brackets):
#   RESULTS_NAME [w12-<date>]  REPS [3]  DAY_EVENTS [86400]  LIVE_RATE [200]  BASE_S [30]  TAIL_S [15]  REPLAY_BATCH [7000]
#   METRICS_PORT [8042]  BACKFILL_PORT [8041]  SINK_METRICS_PORT [8032]  REPLAY_SINK_PORT [8031]  PHASE_TIMEOUT_S [900]
#   SKIP_BUILD [0]  SKIP_MIGRATE [0]  DRY_RUN [0]
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../../.." && pwd)
cd "$REPO"

RESULTS_NAME=${RESULTS_NAME:-w12-$(date +%Y%m%d-%H%M)}
export REPS=${REPS:-3}
export DAY_EVENTS=${DAY_EVENTS:-86400}
export LIVE_RATE=${LIVE_RATE:-200}
export BASE_S=${BASE_S:-30}
export TAIL_S=${TAIL_S:-15}
export REPLAY_BATCH=${REPLAY_BATCH:-7000}
export METRICS_PORT=${METRICS_PORT:-8042}
export BACKFILL_PORT=${BACKFILL_PORT:-8041}
export SINK_METRICS_PORT=${SINK_METRICS_PORT:-8032}
export REPLAY_SINK_PORT=${REPLAY_SINK_PORT:-8031}
export PHASE_TIMEOUT_S=${PHASE_TIMEOUT_S:-900}
SKIP_BUILD=${SKIP_BUILD:-0}
SKIP_MIGRATE=${SKIP_MIGRATE:-0}
DRY_RUN=${DRY_RUN:-0}

OUT="$HERE/results/$RESULTS_NAME"
export W12_OUT="$OUT"

log() { printf '[w12 %(%H:%M:%S)T] %s\n' -1 "$*"; }
die() { log "ERROR: $*"; exit 1; }
chq() { docker exec -i ep-clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" "$@"' sh "$@"; }
running() { [ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" = true ]; }

plan() {
  log "plan: $REPS repeat(s), each a fresh pipeline; results -> $OUT"
  log "  day: $DAY_EVENTS events over 2026-11-28; live: $LIVE_RATE events/s for a second tenant from the baseline ($BASE_S s) to the end"
  log "  replays of the day: processor backfill (Path B, additive table), then a raw replay with batches of $REPLAY_BATCH (events_raw, Path A)"
  log "  about $(( REPS * (DAY_EVENTS / 2000 + BASE_S + 2 * TAIL_S + 150) / 60 )) min (+ build); processes on :$METRICS_PORT (live processor), :$BACKFILL_PORT (backfill), :$SINK_METRICS_PORT (sink), :$REPLAY_SINK_PORT (replay sink)"
  return 0
}

preflight() {
  local c
  for c in ep-clickhouse ep-kafka1 ep-schema-registry ep-postgres; do running "$c" || die "container $c is not running (make up)"; done
  running ep-prometheus || log "WARNING: ep-prometheus is not running: the dashboard will be empty (the TSV files are still complete)"
  for c in "$METRICS_PORT" "$BACKFILL_PORT" "$SINK_METRICS_PORT" "$REPLAY_SINK_PORT"; do
    ss -ltn "sport = :$c" | grep -q LISTEN && die "port $c is in use (a process of the live pipeline?)"
  done
  [ -f services/sink-clickhouse/.env.test ] || die "services/sink-clickhouse/.env.test is missing (copy .env.test.example)"
  return 0
}

record_env() {
  {
    echo "date: $(date -Iseconds)"
    echo "git: $(git rev-parse --short HEAD)$(git diff --quiet || echo ' (dirty)')"
    echo "kernel: $(uname -r)  cpus: $(nproc)  memory: $(awk '/MemTotal/ {printf "%.1f GiB", $2 / 1048576}' /proc/meminfo)"
    echo "node: $(node --version)"
    echo "clickhouse: $(chq -q 'SELECT version()')  limits: $(docker inspect -f 'cpus={{.HostConfig.NanoCpus}} mem={{.HostConfig.Memory}}' ep-clickhouse)"
    echo "REPS=$REPS DAY_EVENTS=$DAY_EVENTS LIVE_RATE=$LIVE_RATE BASE_S=$BASE_S TAIL_S=$TAIL_S REPLAY_BATCH=$REPLAY_BATCH"
    echo "processor: EARLY_EMIT=false (pipeline default), ALLOWED_LATENESS_MS=${ALLOWED_LATENESS_MS:-default}; sink: CH_FLUSH_INTERVAL_MS=300 (pipeline default)"
  } > "$OUT/env.txt"
}

plan
if [ "$DRY_RUN" = 1 ]; then
  log "DRY_RUN=1: nothing was started or measured"
  exit 0
fi
preflight
mkdir -p "$OUT"
record_env
if [ "$SKIP_BUILD" != 1 ]; then
  log "build: processor, sink-clickhouse and the suite's packages"
  pnpm --filter @eventpulse/clickhouse --filter @eventpulse/windowing --filter @eventpulse/agg-queries build >/dev/null
  pnpm --filter @eventpulse/sink-clickhouse --filter @eventpulse/processor build >/dev/null
fi
[ "$SKIP_MIGRATE" = 1 ] || make -s migrate-test ch-migrate-test >/dev/null
status=0
pnpm --filter @eventpulse/stream-tests exec vitest run --config ./vitest.config.w12.ts || status=$?

log "done: $OUT"
python3 loadtests/k6/analyze.py table "$OUT/summary.tsv" 2>/dev/null | cut -c1-220 || column -t -s $'\t' "$OUT/summary.tsv" | cut -c1-220
log "charts: make w12-chart NAME=$RESULTS_NAME"
exit $status
