#!/usr/bin/env bash
# W13 Custom vs Kafka Streams: one command for the whole experiment.
#
# The same 1-minute tumbling aggregate with late-data handling in two engines, fed the same events:
#   custom    services/processor + the agg sink into Path B (the Stage 4 pipeline of tests/stream)
#   ks-alos   kstreams/ (Kafka Streams, Java), at_least_once
#   ks-eos    kstreams/, exactly_once_v2
# Per run (tests/stream/bench/w13.bench.ts): a clean drain of a backlog (throughput, time until every window is final,
# CPU, memory, correctness against all produced events and against the custom engine), the same with a SIGKILL at half
# the backlog (restart time, duplicates in the output), and a restart from the changelog (Kafka Streams, state directory
# deleted) or from the Postgres checkpoints (custom). Lines of code are counted into loc.tsv.
#
# Usage (from the repo root or from this folder):
#   DRY_RUN=1 ./run.sh                                         the plan; changes nothing
#   REPS=1 BACKLOG=50000 RESULTS_NAME=w13-trial ./run.sh       plumbing trial (never quoted)
#   ./run.sh                                                   the full experiment
#
# Env (defaults in brackets):
#   RESULTS_NAME [w13-<date>]  REPS [3]  ENGINES [custom,ks-alos,ks-eos]  BACKLOG [300000]  LATE_FRAC [0.02]
#   SESSION_TIMEOUT_MS [10000]  GRACE_MS [130000]  KS_HEAP [512m]  KS_COMMIT_INTERVAL_MS [Kafka Streams default]
#   METRICS_PORT [8042] (custom)  KS_METRICS_PORT [8040]  SINK_METRICS_PORT [8032]  PHASE_TIMEOUT_S [600]
#   SKIP_BUILD [0]  SKIP_MIGRATE [0]  DRY_RUN [0]
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../../../.." && pwd)
cd "$REPO"

RESULTS_NAME=${RESULTS_NAME:-w13-$(date +%Y%m%d-%H%M)}
export REPS=${REPS:-3}
export ENGINES=${ENGINES:-custom,ks-alos,ks-eos}
export BACKLOG=${BACKLOG:-300000}
export LATE_FRAC=${LATE_FRAC:-0.02}
export SESSION_TIMEOUT_MS=${SESSION_TIMEOUT_MS:-10000}
export GRACE_MS=${GRACE_MS:-130000}
export KS_HEAP=${KS_HEAP:-512m}
export KS_COMMIT_INTERVAL_MS=${KS_COMMIT_INTERVAL_MS:-}
export METRICS_PORT=${METRICS_PORT:-8042}
export KS_METRICS_PORT=${KS_METRICS_PORT:-8040}
export SINK_METRICS_PORT=${SINK_METRICS_PORT:-8032}
export PHASE_TIMEOUT_S=${PHASE_TIMEOUT_S:-600}
export KS_JAR="$HERE/kstreams/target/w13-kstreams.jar"
SKIP_BUILD=${SKIP_BUILD:-0}
SKIP_MIGRATE=${SKIP_MIGRATE:-0}
DRY_RUN=${DRY_RUN:-0}

OUT="$HERE/results/$RESULTS_NAME"
export W13_OUT="$OUT"

log() { printf '[w13 %(%H:%M:%S)T] %s\n' -1 "$*"; }
die() { log "ERROR: $*"; exit 1; }
running() { [ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" = true ]; }
# Code lines: no blank lines, no comment-only lines.
loc() { cat "$@" | grep -cvE '^\s*($|//|\*|/\*|<!--)' || true; }

plan() {
  local n; n=$(awk -F, '{print NF}' <<< "$ENGINES")
  log "plan: $REPS repeat(s) x $n engine(s) [$ENGINES], order rotated per repeat; results -> $OUT"
  log "  per run: backlog A ($BACKLOG events, ${LATE_FRAC} late) clean drain; backlog B with a SIGKILL at half; restart/restore"
  log "  lateness: Kafka Streams grace ${GRACE_MS} ms = processor out-of-orderness 10 s + allowed lateness 120 s; session timeout ${SESSION_TIMEOUT_MS} ms for both"
  log "  about $(( REPS * n * (BACKLOG / 5000 + 90) / 60 )) min (+ build); custom on :$METRICS_PORT (sink :$SINK_METRICS_PORT), Kafka Streams on :$KS_METRICS_PORT"
  return 0
}

preflight() {
  local c
  for c in ep-clickhouse ep-kafka1 ep-schema-registry ep-postgres; do running "$c" || die "container $c is not running (make up)"; done
  running ep-prometheus || log "WARNING: ep-prometheus is not running: the dashboard will be empty (the TSV files are still complete)"
  for c in "$METRICS_PORT" "$KS_METRICS_PORT" "$SINK_METRICS_PORT"; do
    ss -ltn "sport = :$c" | grep -q LISTEN && die "port $c is in use (a process of the live pipeline?)"
  done
  command -v java >/dev/null || die "java is not installed (Kafka Streams needs a JRE 17+)"
  [ "$SKIP_BUILD" = 1 ] || command -v mvn >/dev/null || die "mvn is not installed (or SKIP_BUILD=1 with a built $KS_JAR)"
  [ -f services/sink-clickhouse/.env.test ] || die "services/sink-clickhouse/.env.test is missing (copy .env.test.example)"
  return 0
}

count_loc() {
  local ws=packages/windowing/src pr=services/processor/src ks="$HERE/kstreams/src/main/java/eventpulse/w13/Main.java"
  {
    printf 'part\tfiles\tcode_lines\n'
    printf 'custom: windowing engine (packages/windowing/src, no specs)\t%s\t%s\n' "$(find $ws -name '*.ts' ! -name '*.spec.ts' | wc -l)" "$(loc $(find $ws -name '*.ts' ! -name '*.spec.ts'))"
    printf 'custom: processor service (services/processor/src, no specs)\t%s\t%s\n' "$(find $pr -name '*.ts' ! -name '*.spec.ts' | wc -l)" "$(loc $(find $pr -name '*.ts' ! -name '*.spec.ts'))"
    printf 'custom: specs (both folders)\t%s\t%s\n' "$(find $ws $pr -name '*.spec.ts' | wc -l)" "$(loc $(find $ws $pr -name '*.spec.ts'))"
    printf 'kstreams: topology (TOPOLOGY BEGIN..END)\t1\t%s\n' "$(sed -n '/TOPOLOGY BEGIN/,/TOPOLOGY END/p' "$ks" | grep -cvE '^\s*($|//|\*|/\*)' || true)"
    printf 'kstreams: whole Main.java (with metrics and HTTP)\t1\t%s\n' "$(loc "$ks")"
    printf 'kstreams: pom.xml\t1\t%s\n' "$(loc "$HERE/kstreams/pom.xml")"
  } > "$OUT/loc.tsv"
}

record_env() {
  {
    echo "date: $(date -Iseconds)"
    echo "git: $(git rev-parse --short HEAD)$(git diff --quiet || echo ' (dirty)')"
    echo "kernel: $(uname -r)  cpus: $(nproc)  memory: $(awk '/MemTotal/ {printf "%.1f GiB", $2 / 1048576}' /proc/meminfo)"
    echo "node: $(node --version)"
    echo "java: $(java -version 2>&1 | head -1)"
    echo "kafka streams: $(grep -m1 -o '<kafka.version>[^<]*' "$HERE/kstreams/pom.xml" | cut -d'>' -f2)  broker image: $(docker inspect -f '{{.Config.Image}}' ep-kafka1)"
    echo "REPS=$REPS ENGINES=$ENGINES BACKLOG=$BACKLOG LATE_FRAC=$LATE_FRAC SESSION_TIMEOUT_MS=$SESSION_TIMEOUT_MS GRACE_MS=$GRACE_MS KS_HEAP=$KS_HEAP KS_COMMIT_INTERVAL_MS=${KS_COMMIT_INTERVAL_MS:-default}"
    echo "custom processor: EARLY_EMIT=false (pipeline default), CHECKPOINT_INTERVAL_MS=${CHECKPOINT_INTERVAL_MS:-5000 default}, IDLE_TIMEOUT_MS=86400000 (bench)"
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
count_loc
if [ "$SKIP_BUILD" != 1 ]; then
  log "build: processor, sink-clickhouse and the suite's packages; kstreams (mvn package)"
  pnpm --filter @eventpulse/clickhouse --filter @eventpulse/windowing --filter @eventpulse/agg-queries build >/dev/null
  pnpm --filter @eventpulse/sink-clickhouse --filter @eventpulse/processor build >/dev/null
  (cd "$HERE/kstreams" && mvn -q -B package -DskipTests) || die "mvn package failed"
fi
[ -f "$KS_JAR" ] || die "$KS_JAR is missing"
[ "$SKIP_MIGRATE" = 1 ] || make -s migrate-test ch-migrate-test >/dev/null
status=0
pnpm --filter @eventpulse/stream-tests exec vitest run --config ./vitest.config.w13.ts || status=$?

log "done: $OUT"
column -t -s $'\t' "$OUT/loc.tsv"
python3 loadtests/k6/analyze.py table "$OUT/summary.tsv" 2>/dev/null | cut -c1-220 || column -t -s $'\t' "$OUT/summary.tsv" | cut -c1-220
log "charts: make w13-chart NAME=$RESULTS_NAME"
exit $status
