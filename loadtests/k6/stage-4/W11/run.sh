#!/usr/bin/env bash
# W11 Time pitfalls: one command for the whole experiment.
#
# The harness is tests/stream/bench/w11.bench.ts (through vitest.config.w11.ts). A correctness experiment: about 2,300
# events around UTC and local midnights, a month and a year end, and the EU / US DST switches, each occurred_at written
# the way a client in some zone sends it (local wall clock + offset), go through the ingest API's parser and a fresh
# Stage 4 pipeline per repeat. The bench compares the window assignment of Path B and Path A with counts computed
# from the epoch milliseconds, and measures two pitfalls on the same data: parsing without the offset, and rolling
# UTC 1h windows up into local days. It also runs the API parser on a table of tricky occurred_at strings.
#
# Usage (from the repo root or from this folder):
#   DRY_RUN=1 ./run.sh                          the plan; changes nothing
#   REPS=1 RESULTS_NAME=w11-trial ./run.sh      plumbing trial (never quoted)
#   ./run.sh                                    the full experiment
#
# Env (defaults in brackets):
#   RESULTS_NAME [w11-<date>]  REPS [3]  METRICS_PORT [8042]  SKIP_BUILD [0]  SKIP_MIGRATE [0]  DRY_RUN [0]
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../../.." && pwd)
cd "$REPO"

RESULTS_NAME=${RESULTS_NAME:-w11-$(date +%Y%m%d-%H%M)}
export REPS=${REPS:-3}
export METRICS_PORT=${METRICS_PORT:-8042}
SKIP_BUILD=${SKIP_BUILD:-0}
SKIP_MIGRATE=${SKIP_MIGRATE:-0}
DRY_RUN=${DRY_RUN:-0}

OUT="$HERE/results/$RESULTS_NAME"
export W11_OUT="$OUT"

log() { printf '[w11 %(%H:%M:%S)T] %s\n' -1 "$*"; }
die() { log "ERROR: $*"; exit 1; }
chq() { docker exec -i ep-clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" "$@"' sh "$@"; }
running() { [ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" = true ]; }

plan() {
  log "plan: $REPS repeat(s), each a fresh pipeline with ~2,330 events (315 boundary events in 7 zones, 6 day sweeps of 336); results -> $OUT"
  log "  checks: window assignment of Path B and Path A (1m, 1h, 5m_s1m) vs expected; reference diffs; naive parsing; local daily rollups; the API parser table"
  log "  about $(( REPS * 60 / 60 + 1 )) min (+ build); processor on :$METRICS_PORT"
  return 0
}

preflight() {
  local c
  for c in ep-clickhouse ep-kafka1 ep-schema-registry ep-postgres; do running "$c" || die "container $c is not running (make up)"; done
  running ep-prometheus || log "WARNING: ep-prometheus is not running: the dashboard will be empty (the TSV files are still complete)"
  ss -ltn "sport = :$METRICS_PORT" | grep -q LISTEN && die "port $METRICS_PORT is in use (a processor of the live pipeline?)"
  [ -f services/sink-clickhouse/.env.test ] || die "services/sink-clickhouse/.env.test is missing (copy .env.test.example)"
  return 0
}

record_env() {
  {
    echo "date: $(date -Iseconds)"
    echo "git: $(git rev-parse --short HEAD)$(git diff --quiet || echo ' (dirty)')"
    echo "kernel: $(uname -r)  host TZ: $(date +%Z%z)  TZ env: ${TZ:-unset}"
    echo "node: $(node --version)  ICU: $(node -p 'process.versions.icu')  tz data: $(node -p 'process.versions.tz')"
    echo "clickhouse: $(chq -q 'SELECT version()')  server timezone: $(chq -q 'SELECT timezone()')  tz data: $(chq -q "SELECT value FROM system.build_options WHERE name = 'TZDATA_VERSION'" 2>/dev/null || echo '?')"
    echo "REPS=$REPS"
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
pnpm --filter @eventpulse/stream-tests exec vitest run --config ./vitest.config.w11.ts || status=$?

log "done: $OUT"
for f in summary.tsv localday.tsv naive.tsv ingest.tsv; do
  [ -f "$OUT/$f" ] || continue
  log "$f"
  python3 loadtests/k6/analyze.py table "$OUT/$f" 2>/dev/null | cut -c1-220 || column -t -s $'\t' "$OUT/$f" | cut -c1-220
done
log "charts: make w11-chart NAME=$RESULTS_NAME"
exit $status
