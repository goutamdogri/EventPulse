#!/usr/bin/env bash
# R11 Alert storm: thousands of rules of one tenant fire in the same window, with the per-tenant outbound action rate
# limit on or off, next to a quiet tenant with one rule; the whole outbound path runs (rule engine -> outbox -> relay ->
# notifier -> webhook receiver) and the quiet tenant's end-to-end latency is the verdict.
# ONE command runs the whole experiment:  ./run.sh
#
# There is no k6 here: the rule engine reads aggregates.out. The driver is a vitest file next to the rules e2e suite
# (tests/rules/experiments/r11.exp-spec.ts, config tests/rules/vitest.config.r11.ts) that reuses the notifier lane:
# admin-api and outbox-relay on the TEST database, an in-process webhook-sim, throw-away topics, the rule engine (on
# :$ENGINE_PORT) and one notifier (on :$NOTIFIER_PORT), both scraped by Prometheus. One TSV row per cell.
#
# Setup: one storm tenant per level with N rules (created through the admin API, about 1 min for 6100 rules), a quiet
# tenant with 1 rule. Per cell: w0 (nothing), w1 (every rule FIRING), w2 after GAP_S or the drain (every rule RESOLVED).
#
# Usage:  DRY_RUN=1 ./run.sh
#         REPS=1 LEVELS=100 RESULTS_NAME=r11-trial ./run.sh     plumbing trial (never quoted)
#         ./run.sh                                          the full experiment (about 30 min)
set -euo pipefail

# ---- 1. Settings ----------------------------------------------------------------
EXP_ID="R11"
RESULTS_NAME="${RESULTS_NAME:-r11-$(date +%Y%m%d-%H%M)}"
LEVELS="${LEVELS:-100,1000,5000}"     # rules of the storm tenant (one tenant per level)
VARIANTS="${VARIANTS:-limit,nolimit}"
REPS="${REPS:-3}"
GAP_S="${GAP_S:-20}"                 # w2 is produced at least this long after w1
DRAIN_S="${DRAIN_S:-240}"            # per window, the longest wait for every storm action to be delivered
ACTION_RATE="${ACTION_RATE:-60}"     # action_rate_per_min of every tenant (the default)
ENGINE_PORT="${ENGINE_PORT:-8061}"
NOTIFIER_PORT="${NOTIFIER_PORT:-8070}"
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
log() { printf '[r11 %(%H:%M:%S)T] %s\n' -1 "$*"; }

# ---- 3. Plan -------------------------------------------------------------------
n_levels=$(tr ',' '\n' <<<"$LEVELS" | wc -l)
n_var=$(tr ',' '\n' <<<"$VARIANTS" | wc -l)
cells=$(( REPS * n_levels * n_var ))
total_rules=$(tr ',' '+' <<<"$LEVELS" | bc)
log "R11 plan: $cells cells = $REPS reps x levels [$LEVELS] x variants [$VARIANTS]; $total_rules storm rules + 1 quiet rule"
log "  engine :$ENGINE_PORT, notifier :$NOTIFIER_PORT; action_rate_per_min $ACTION_RATE; w2 >= ${GAP_S}s after w1"
log "  about $(( cells * 75 / 60 + total_rules / 100 / 60 + 3 )) min; results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  log "  driver: $TESTS/experiments/r11.exp-spec.ts (vitest --config vitest.config.r11.ts)"
  log "DRY_RUN=1: nothing was built, started or measured"
  exit 0
fi

# ---- 4. Preflight ---------------------------------------------------------------------
for c in node pnpm npx curl jq ss bc; do command -v "$c" >/dev/null || die "'$c' not found"; done
[ -f "$REPO/services/sink-clickhouse/.env.test" ] || die "services/sink-clickhouse/.env.test missing (the test database settings)"
for port in "$ENGINE_PORT" "$NOTIFIER_PORT"; do
  [ -z "$(ss -Htln "( sport = :$port )")" ] || die "something already listens on :$port (the pipeline's rule engine / notifier? stop it: Prometheus scrapes these ports)"
done
subjects=$(curl -fsS --max-time 3 "$SCHEMA_REGISTRY_URL/subjects") || die "schema registry not reachable at $SCHEMA_REGISTRY_URL (make up)"
for s in aggregates.out-value actions.pending-value; do grep -q "$s" <<<"$subjects" || die "schema $s not registered (make schemas)"; done

mkdir -p "$OUT"
{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)"
  echo "settings: LEVELS=$LEVELS VARIANTS=$VARIANTS REPS=$REPS GAP_S=$GAP_S DRAIN_S=$DRAIN_S ACTION_RATE=$ACTION_RATE ENGINE_PORT=$ENGINE_PORT NOTIFIER_PORT=$NOTIFIER_PORT"
  echo "rules: count of r11.err > 10, for 1, clear 1, cooldown 0; stream per cell: w0 count 5, w1 count 50, w2 count 5"
  echo "limits (all tenants): action_rate_per_min $ACTION_RATE, action_concurrency 4 (default), max_rules 10000; endpoints max_concurrency 8"
  echo "engine: lane defaults (grace 0, tick 200 ms, batch 4); limit = ACTION_RATE_LIMIT_ENABLED=true (bucket cleared per cell), nolimit = false"
  echo "notifier: lane defaults (NOTIFIER_WORKERS 32, retry delays 300/600/1200 ms); relay: lane defaults (poll 50 ms, batch 100)"
} > "$OUT/env.txt"
printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"

if [ "$BUILD" = 1 ]; then
  log "building the lane's services and migrating the test database"
  ( cd "$REPO" && make migrate-test >/dev/null && pnpm --filter @eventpulse/rules-tests pretest:e2e >/dev/null )
fi

# ---- 5. Run ---------------------------------------------------------------------------
log "driver running ($cells cells)"
t0=$(date +%s); st=ok
( cd "$TESTS" && R11_OUT="$SUMMARY_TSV" R11_LEVELS="$LEVELS" R11_VARIANTS="$VARIANTS" R11_REPS="$REPS" R11_GAP_S="$GAP_S" \
    R11_DRAIN_S="$DRAIN_S" R11_ACTION_RATE="$ACTION_RATE" R11_ENGINE_PORT="$ENGINE_PORT" R11_NOTIFIER_PORT="$NOTIFIER_PORT" \
    npx vitest run --config ./vitest.config.r11.ts ) >"$OUT/driver.log" 2>&1 || st=FAILED
t1=$(date +%s)
printf 'r11-all\tmeasured\t%s\t%s\t%s\n' "$t0" "$t1" "$st" >>"$RUNS_TSV"
[ "$st" = ok ] || log "WARN: the driver failed (see $OUT/driver.log); rows written so far are in summary.tsv"

# ---- 6. Summary -----------------------------------------------------------------------
if [ -s "$SUMMARY_TSV" ]; then
  log "per cell: storm actions, engine commit, outbox / notifier backlog, drain, quiet tenant latency (ms):"
  cut -f2-4,9-12,16,17,18,20,23,24,25,27 "$SUMMARY_TSV" | column -t -s $'\t'
  log "mean over repeats per level x variant:"
  awk -F'\t' 'NR > 1 { k = sprintf("%5d %-8s", $3, $4); n[k]++; e[k] += $10; o[k] += $18; d[k] += $23; f[k] += $25; r[k] += $27 }
    END { for (k in n) printf "%s n=%d  enqueued=%7.0f  outbox_max=%6.0f  drain_w1=%7.0f  quiet_fire_e2e=%7.0f  quiet_resolve_e2e=%7.0f\n", k, n[k], e[k]/n[k], o[k]/n[k], d[k]/n[k], f[k]/n[k], r[k]/n[k] }' "$SUMMARY_TSV" | sort -n
fi
log "done. Grafana: engine :$ENGINE_PORT and notifier :$NOTIFIER_PORT between $(date -d @"$t0" +%T) and $(date -d @"$t1" +%T)."
