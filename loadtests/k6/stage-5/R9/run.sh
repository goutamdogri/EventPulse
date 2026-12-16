#!/usr/bin/env bash
# R9 Rule engine duplicates and flapping: feed the rule engine a scripted, oscillating aggregates stream and count what
# it writes, on a first read, on a replay, and after a crash at every rule-engine crash point.
# ONE command runs the whole experiment:  ./run.sh
#
# There is no k6 here: the rule engine reads aggregates.out, not HTTP. The driver is a vitest file next to the rules
# e2e suite (tests/rules/experiments/r9.exp-spec.ts, config tests/rules/vitest.config.r9.ts) that reuses its lane: a
# throw-away tenant with admin-api and outbox-relay on the TEST database, throw-away aggregates.out / actions /
# config.changed topics, and the rule-engine process (on :$ENGINE_PORT, scraped by Prometheus). It writes one TSV row
# per rule and scenario, plus an "all" row.
#
# Per seed (= repeat): 60 one-minute windows of event time, count uniform in 85..115 around the threshold 100; four
# rules (bare, hyst, for2, full); scenarios flap, replay, crash at each of the 4 crash points.
#
# Usage:  DRY_RUN=1 ./run.sh
#         SEEDS=1 SCENARIOS=flap,replay RESULTS_NAME=r9-trial ./run.sh     plumbing trial (never quoted)
#         ./run.sh                                          the full experiment (about 10 min)
set -euo pipefail

# ---- 1. Settings ----------------------------------------------------------------
EXP_ID="R9"
RESULTS_NAME="${RESULTS_NAME:-r9-$(date +%Y%m%d-%H%M)}"
SEEDS="${SEEDS:-1,2,3}"
SCENARIOS="${SCENARIOS:-flap,replay,crash}"
WINDOWS="${WINDOWS:-60}"
ENGINE_PORT="${ENGINE_PORT:-8061}"
BUILD="${BUILD:-1}"                   # 1 = build the services the lane spawns and migrate the test database first
SCHEMA_REGISTRY_URL="${SCHEMA_REGISTRY_URL:-http://localhost:8081}"
DRY_RUN="${DRY_RUN:-0}"

# ---- 2. Paths ----------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../../../.." && pwd)"
TESTS="$REPO/tests/rules"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY_TSV="$OUT/summary.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[r9 %(%H:%M:%S)T] %s\n' -1 "$*"; }

# ---- 3. Plan -------------------------------------------------------------------
n_seeds=$(tr ',' '\n' <<<"$SEEDS" | wc -l)
log "R9 plan: seeds [$SEEDS] x scenarios [$SCENARIOS] ($WINDOWS windows, rules bare/hyst/for2/full), engine on :$ENGINE_PORT"
log "  about $(( n_seeds * 3 + 1 )) min; results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  log "  driver: $TESTS/experiments/r9.exp-spec.ts (vitest --config vitest.config.r9.ts)"
  log "DRY_RUN=1: nothing was built, started or measured"
  exit 0
fi

# ---- 4. Preflight ---------------------------------------------------------------------
for c in node pnpm npx curl jq ss; do command -v "$c" >/dev/null || die "'$c' not found"; done
[ -f "$REPO/services/sink-clickhouse/.env.test" ] || die "services/sink-clickhouse/.env.test missing (the test database settings)"
[ -z "$(ss -Htln "( sport = :$ENGINE_PORT )")" ] || die "something already listens on :$ENGINE_PORT (a second rule engine?)"
curl -fsS --max-time 3 "$SCHEMA_REGISTRY_URL/subjects" | grep -q 'aggregates.out-value' || die "schema aggregates.out-value not registered at $SCHEMA_REGISTRY_URL (make up / make schemas)"

mkdir -p "$OUT"
{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)"
  echo "settings: SEEDS=$SEEDS SCENARIOS=$SCENARIOS WINDOWS=$WINDOWS ENGINE_PORT=$ENGINE_PORT; engine ACTION_RATE_LIMIT_ENABLED=false, RULE_EVAL_GRACE_MS=0 (lane defaults)"
  echo "rules: bare (>100), hyst (>100 clear 90), for2 (>100 for 2 clear 2), full (>100 clear 90 for 2 clear 2 cooldown 600 s)"
} > "$OUT/env.txt"
printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"

if [ "$BUILD" = 1 ]; then
  log "building the lane's services and migrating the test database"
  ( cd "$REPO" && make migrate-test >/dev/null && pnpm --filter @eventpulse/rules-tests pretest:e2e >/dev/null )
fi

# ---- 5. Run ---------------------------------------------------------------------------
log "driver running (one vitest test per seed)"
t0=$(date +%s); st=ok
( cd "$TESTS" && R9_OUT="$SUMMARY_TSV" R9_SEEDS="$SEEDS" R9_SCENARIOS="$SCENARIOS" R9_WINDOWS="$WINDOWS" R9_ENGINE_PORT="$ENGINE_PORT" \
    npx vitest run --config ./vitest.config.r9.ts ) >"$OUT/driver.log" 2>&1 || st=FAILED
t1=$(date +%s)
printf 'r9-all\tmeasured\t%s\t%s\t%s\n' "$t0" "$t1" "$st" >>"$RUNS_TSV"
[ "$st" = ok ] || log "WARN: the driver failed (see $OUT/driver.log); rows written so far are in summary.tsv"

# ---- 6. Summary -----------------------------------------------------------------------
if [ -s "$SUMMARY_TSV" ]; then
  log "per scenario, all rules together (match = the engine wrote exactly what the state machine computes):"
  awk -F'\t' 'NR == 1 || $4 == "all"' "$SUMMARY_TSV" | cut -f2,3,6-19 | column -t -s $'\t'
  log "flap, per rule:"
  awk -F'\t' 'NR == 1 || ($3 == "flap" && $4 != "all")' "$SUMMARY_TSV" | cut -f2,4,6-14 | column -t -s $'\t'
fi
log "done. Grafana: the engine on :$ENGINE_PORT between $(date -d @"$t0" +%T) and $(date -d @"$t1" +%T)."
