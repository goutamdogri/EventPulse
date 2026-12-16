#!/usr/bin/env bash
# R10 Webhook endpoint failures: three healthy tenants deliver webhooks next to one tenant whose endpoint fails
# (500s, slow, hang, intermittent, permanent 400), with the notifier's bulkheads and breaker on (protected) or off
# (unprotected); then the endpoint is fixed, the backlog drains and the DLQ is replayed with dlq-replay.
# ONE command runs the whole experiment:  ./run.sh
#
# There is no k6 here: the notifier reads actions.pending, not HTTP. The driver is a vitest file next to the rules e2e
# suite (tests/rules/experiments/r10.exp-spec.ts, config tests/rules/vitest.config.r10.ts) that reuses the notifier
# lane: admin-api and outbox-relay on the TEST database, an in-process webhook-sim, throw-away actions / retry / DLQ
# topics, and the notifier process (on :$NOTIFIER_PORT, scraped by Prometheus). One TSV row per cell.
#
# Per cell: BASE_S healthy only, FAULT_S with the bad tenant sending into its failing endpoint, then the endpoint is
# fixed and RECOVERY_S healthy only, then the drain and the DLQ replay. Modes x protection, REPS repeats, the order of
# protected / unprotected alternated per repeat; the ok control once per repeat.
#
# Usage:  DRY_RUN=1 ./run.sh
#         REPS=1 MODES=ok,hang RESULTS_NAME=r10-trial ./run.sh     plumbing trial (never quoted)
#         ./run.sh                                          the full experiment (about 45 min)
set -euo pipefail

# ---- 1. Settings ----------------------------------------------------------------
EXP_ID="R10"
RESULTS_NAME="${RESULTS_NAME:-r10-$(date +%Y%m%d-%H%M)}"
MODES="${MODES:-ok,status:500,slow:5000,hang,flaky:0.3,status:400}"
PROTECTIONS="${PROTECTIONS:-protected,unprotected}"
REPS="${REPS:-3}"
BASE_S="${BASE_S:-10}"; FAULT_S="${FAULT_S:-20}"; RECOVERY_S="${RECOVERY_S:-15}"; DRAIN_S="${DRAIN_S:-60}"
HEALTHY_RATE="${HEALTHY_RATE:-15}"   # actions/s over the 3 healthy tenants
BAD_RATE="${BAD_RATE:-20}"           # actions/s of the bad tenant during the fault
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
log() { printf '[r10 %(%H:%M:%S)T] %s\n' -1 "$*"; }

# ---- 3. Plan -------------------------------------------------------------------
n_modes=$(tr ',' '\n' <<<"$MODES" | grep -vc '^ok$' || true)
n_prot=$(tr ',' '\n' <<<"$PROTECTIONS" | wc -l)
has_ok=$(tr ',' '\n' <<<"$MODES" | grep -c '^ok$' || true)
cells=$(( REPS * (n_modes * n_prot + has_ok) ))
log "R10 plan: $cells cells = $REPS reps x (modes [$MODES] x [$PROTECTIONS], ok once), notifier on :$NOTIFIER_PORT"
log "  per cell ${BASE_S}s base + ${FAULT_S}s fault + ${RECOVERY_S}s recovery (+ drain, DLQ replay); healthy $HEALTHY_RATE/s, bad $BAD_RATE/s"
log "  about $(( cells * (BASE_S + FAULT_S + RECOVERY_S + 35) / 60 + 2 )) min; results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  log "  driver: $TESTS/experiments/r10.exp-spec.ts (vitest --config vitest.config.r10.ts)"
  log "DRY_RUN=1: nothing was built, started or measured"
  exit 0
fi

# ---- 4. Preflight ---------------------------------------------------------------------
for c in node pnpm npx curl jq ss; do command -v "$c" >/dev/null || die "'$c' not found"; done
[ -f "$REPO/services/sink-clickhouse/.env.test" ] || die "services/sink-clickhouse/.env.test missing (the test database settings)"
[ -z "$(ss -Htln "( sport = :$NOTIFIER_PORT )")" ] || die "something already listens on :$NOTIFIER_PORT (the pipeline's notifier? stop it: Prometheus scrapes only this port)"
curl -fsS --max-time 3 "$SCHEMA_REGISTRY_URL/subjects" | grep -q 'actions.pending-value' || die "schema actions.pending-value not registered at $SCHEMA_REGISTRY_URL (make up / make schemas)"

mkdir -p "$OUT"
{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)"
  echo "settings: MODES=$MODES PROTECTIONS=$PROTECTIONS REPS=$REPS BASE_S=$BASE_S FAULT_S=$FAULT_S RECOVERY_S=$RECOVERY_S DRAIN_S=$DRAIN_S HEALTHY_RATE=$HEALTHY_RATE BAD_RATE=$BAD_RATE NOTIFIER_PORT=$NOTIFIER_PORT"
  echo "notifier: NOTIFIER_WORKERS=32 (default), ACTION_RETRY_DELAYS_MS=1000,3000,6000, BREAKER_OPEN_MS=3000, BREAKER_MAX_OPEN_MS=15000, CAP_DEFER_MS=1000 (default)"
  echo "protected: bad endpoint max_concurrency 2 timeout_ms 2000, action_concurrency 4, breaker 5 / 50 %"
  echo "unprotected: bad endpoint max_concurrency 32 timeout_ms 15000, action_concurrency 256, BREAKER_FAILURES=1000000 BREAKER_ERROR_RATE=0"
  echo "healthy: 3 tenants, endpoint max_concurrency 8, action_concurrency 16, sim mode ok"
} > "$OUT/env.txt"
printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"

if [ "$BUILD" = 1 ]; then
  log "building the lane's services and migrating the test database"
  ( cd "$REPO" && make migrate-test >/dev/null && pnpm --filter @eventpulse/rules-tests pretest:e2e >/dev/null )
fi

# ---- 5. Run ---------------------------------------------------------------------------
log "driver running ($cells cells)"
t0=$(date +%s); st=ok
( cd "$TESTS" && R10_OUT="$SUMMARY_TSV" R10_MODES="$MODES" R10_PROTECTIONS="$PROTECTIONS" R10_REPS="$REPS" R10_BASE_S="$BASE_S" \
    R10_FAULT_S="$FAULT_S" R10_RECOVERY_S="$RECOVERY_S" R10_DRAIN_S="$DRAIN_S" R10_HEALTHY_RATE="$HEALTHY_RATE" R10_BAD_RATE="$BAD_RATE" \
    R10_NOTIFIER_PORT="$NOTIFIER_PORT" npx vitest run --config ./vitest.config.r10.ts ) >"$OUT/driver.log" 2>&1 || st=FAILED
t1=$(date +%s)
printf 'r10-all\tmeasured\t%s\t%s\t%s\n' "$t0" "$t1" "$st" >>"$RUNS_TSV"
[ "$st" = ok ] || log "WARN: the driver failed (see $OUT/driver.log); rows written so far are in summary.tsv"

# ---- 6. Summary -----------------------------------------------------------------------
if [ -s "$SUMMARY_TSV" ]; then
  log "per cell: healthy latency (base / fault p99, ms), bad tenant outcome, breaker, recovery, replay:"
  cut -f2-4,9,12,14,15,16,18-25,29-36 "$SUMMARY_TSV" | column -t -s $'\t'
  log "mean over repeats per mode x protection (healthy fault p99, b_dlq, b_attempts, breaker_opens, drained_after_fix_ms):"
  awk -F'\t' 'NR > 1 { k = $3 " " $4; n[k]++; p[k] += $14; d[k] += $20; a[k] += $22; o[k] += $25; r[k] += $31 }
    END { for (k in n) printf "%-28s n=%d  h_fault_p99=%7.0f  dlq=%6.1f  attempts=%7.1f  opens=%4.1f  drained_after_fix=%7.0f\n", k, n[k], p[k]/n[k], d[k]/n[k], a[k]/n[k], o[k]/n[k], r[k]/n[k] }' "$SUMMARY_TSV" | sort
fi
log "done. Grafana: the notifier on :$NOTIFIER_PORT between $(date -d @"$t0" +%T) and $(date -d @"$t1" +%T)."
