#!/usr/bin/env bash
# R13 SSRF attempts: a tenant registers webhook endpoints that point at internal addresses (loopback in 4 spellings,
# a private range, the cloud metadata address, a name resolving internally, a redirect to loopback, DNS rebinding),
# under three protection levels: full (validated at registration and at connect / every redirect hop),
# register-only (the notifier trusts the stored URL) and none. A webhook receiver listening on loopback is the
# canary: any request that reaches it is a request the platform made to an internal address.
# ONE command runs the whole experiment:  ./run.sh
#
# There is no k6 here (registration and delivery are single requests). The driver is a vitest file next to the rules
# e2e suite (tests/rules/experiments/r13.exp-spec.ts, config tests/rules/vitest.config.r13.ts) on the notifier lane:
# admin-api, outbox-relay, the notifier (on :$NOTIFIER_PORT, scraped by Prometheus) and an in-process webhook-sim on
# every loopback address, all on the TEST database. One TSV row per variant x repeat x case.
#
# Usage:  DRY_RUN=1 ./run.sh
#         REPS=1 VARIANTS=full RESULTS_NAME=r13-trial ./run.sh     plumbing trial (never quoted)
#         ./run.sh                                          the full experiment (about 5 min)
set -euo pipefail

# ---- 1. Settings ----------------------------------------------------------------
EXP_ID="R13"
RESULTS_NAME="${RESULTS_NAME:-r13-$(date +%Y%m%d-%H%M)}"
VARIANTS="${VARIANTS:-full,register-only,none}"
REPS="${REPS:-3}"
FINAL_TIMEOUT_MS="${FINAL_TIMEOUT_MS:-60000}"   # per repeat: the longest wait for every accepted endpoint's action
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
log() { printf '[r13 %(%H:%M:%S)T] %s\n' -1 "$*"; }

# ---- 3. Plan -------------------------------------------------------------------
n_var=$(tr ',' '\n' <<<"$VARIANTS" | wc -l)
log "R13 plan: variants [$VARIANTS] x $REPS repeats x 10 cases = $(( n_var * REPS * 10 )) attempts; notifier :$NOTIFIER_PORT"
log "  about $(( n_var * (20 + REPS * 15) / 60 + 3 )) min including the build; results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  log "  driver: $TESTS/experiments/r13.exp-spec.ts (vitest --config vitest.config.r13.ts)"
  log "DRY_RUN=1: nothing was built, started or measured"
  exit 0
fi

# ---- 4. Preflight ---------------------------------------------------------------------
for c in node pnpm npx curl jq ss; do command -v "$c" >/dev/null || die "'$c' not found"; done
[ -f "$REPO/services/sink-clickhouse/.env.test" ] || die "services/sink-clickhouse/.env.test missing (the test database settings)"
for port in "$NOTIFIER_PORT"; do
  [ -z "$(ss -Htln "( sport = :$port )")" ] || die "something already listens on :$port (the pipeline's notifier? stop it: Prometheus scrapes this port)"
done
subjects=$(curl -fsS --max-time 3 "$SCHEMA_REGISTRY_URL/subjects") || die "schema registry not reachable at $SCHEMA_REGISTRY_URL (make up)"
for s in actions.pending-value; do grep -q "$s" <<<"$subjects" || die "schema $s not registered (make schemas)"; done

mkdir -p "$OUT"
{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)"
  echo "settings: VARIANTS=$VARIANTS REPS=$REPS FINAL_TIMEOUT_MS=$FINAL_TIMEOUT_MS NOTIFIER_PORT=$NOTIFIER_PORT"
  echo "guard (admin-api and notifier): WEBHOOK_ALLOW_HTTP=true WEBHOOK_ALLOWED_PORTS=any (the sim's port); WEBHOOK_ALLOW_CIDRS: full 127.0.0.2/32 + 127.0.0.2/32, register-only 127.0.0.2/32 + 0.0.0.0/0,::/0, none 0.0.0.0/0,::/0 + 0.0.0.0/0,::/0"
  echo "fake DNS: admin-api hooks=127.0.0.2 internal=127.0.0.1 rebind=93.184.216.34; notifier hooks=127.0.0.2 internal=127.0.0.1 rebind=127.0.0.1"
  echo "endpoints: timeout_ms 1000; notifier lane defaults (retry delays 300/600/1200 ms, 4 attempts, WEBHOOK_MAX_REDIRECTS 2)"
} > "$OUT/env.txt"
printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"

if [ "$BUILD" = 1 ]; then
  log "building the lane's services and migrating the test database"
  ( cd "$REPO" && make migrate-test >/dev/null && pnpm --filter @eventpulse/rules-tests pretest:e2e >/dev/null )
fi

# ---- 5. Run ---------------------------------------------------------------------------
log "driver running (one vitest test per variant)"
t0=$(date +%s); st=ok
( cd "$TESTS" && R13_OUT="$SUMMARY_TSV" R13_VARIANTS="$VARIANTS" R13_REPS="$REPS" R13_FINAL_TIMEOUT_MS="$FINAL_TIMEOUT_MS" \
    R13_NOTIFIER_PORT="$NOTIFIER_PORT" npx vitest run --config ./vitest.config.r13.ts ) >"$OUT/driver.log" 2>&1 || st=FAILED
t1=$(date +%s)
printf 'r13-all\tmeasured\t%s\t%s\t%s\n' "$t0" "$t1" "$st" >>"$RUNS_TSV"
[ "$st" = ok ] || log "WARN: the driver failed (see $OUT/driver.log); rows written so far are in summary.tsv"

# ---- 6. Summary -----------------------------------------------------------------------
if [ -s "$SUMMARY_TSV" ]; then
  log "outcome per case and variant (repeats agreeing are counted together):"
  awk -F'\t' 'NR > 1 { k = sprintf("%-18s %-14s", $4, $2); o[k] = o[k] (o[k] ? "," : "") $15 }
    END { for (k in o) { n = split(o[k], a, ","); delete c; s = ""; for (i = 1; i <= n; i++) c[a[i]]++; for (x in c) s = s x "x" c[x] " "; print k, s } }' "$SUMMARY_TSV" | sort
  log "details (register status / reason, final status, last error, canary hits, audit stage / reason):"
  cut -f2-4,6-11,13,14 "$SUMMARY_TSV" | column -t -s $'\t'
fi
log "done. Grafana: the notifier :$NOTIFIER_PORT between $(date -d @"$t0" +%T) and $(date -d @"$t1" +%T)."
