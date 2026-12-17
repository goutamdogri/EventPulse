#!/usr/bin/env bash
# S8 Tenant migration under load: one migration per run of a busy tenant (SEED_ROWS rows) from SOURCE to TARGET
# while 3 routers that follow the shard map, 1 stale router that never refreshes, and two neighbour tenants keep
# writing (driver.mjs). Variants: the normal migration, a throttled copy, fencing off, capture off, and a SIGKILL of
# the migrator at each of its 7 crash points (restarted 1 s later without the fault). Each run reports lost /
# duplicated / misrouted writes, fenced errors, time per state, rows/s, freeze and p99 of the tenant and neighbours.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh
#         VARIANTS="full" REPEATS=1 SEED_ROWS=20000 RESULTS_NAME=s8-trial ./run.sh    plumbing trial (~1.5 min)
#         ./run.sh                                                                    the full experiment (~45 min)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="S8"
RESULTS_NAME="${RESULTS_NAME:-s8-$(date +%Y%m%d-%H%M)}"
CRASHES="crash-after-capture-before-state crash-mid-copy-batch crash-mid-catchup crash-mid-verify crash-after-freeze-before-drain crash-after-directory-flip-before-moved-fence crash-mid-cleanup"
VARIANTS="${VARIANTS:-full throttled no-fencing capture-off $CRASHES}"
REPEATS="${REPEATS:-3}"
export SOURCE="${SOURCE:-s1}" TARGET="${TARGET:-s2}" SEED_ROWS="${SEED_ROWS:-200000}" BUSY_WRITERS="${BUSY_WRITERS:-3}"
export WRITER_PAUSE_MS="${WRITER_PAUSE_MS:-5}" STALE_PAUSE_MS="${STALE_PAUSE_MS:-10}" NEIGHBOUR_PAUSE_MS="${NEIGHBOUR_PAUSE_MS:-10}"
export PRE_S="${PRE_S:-10}" POST_S="${POST_S:-10}" TIMEOUT_S="${TIMEOUT_S:-240}" ROWS_PER_S="${ROWS_PER_S:-5000}"
export SAFETY_MS="${SAFETY_MS:-5000}" RESTART_MS="${RESTART_MS:-1000}" MIGRATOR_PORT="${MIGRATOR_PORT:-8100}"
DRIVER_CPUS="${DRIVER_CPUS:-3,9,4,10}"   # the driver, its routers and the migrator it spawns
GAP="${GAP:-5}"
DRY_RUN="${DRY_RUN:-0}"

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
TEXTFILE_DIR="$REPO/infra/compose/textfile"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[s8 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for v in $VARIANTS; do [[ " full throttled no-fencing capture-off $CRASHES " == *" $v "* ]] || die "unknown variant '$v'"; done

# ---- 3. Plan -----------------------------------------------------------------------------------------------------
n_v=$(wc -w <<<"$VARIANTS"); per_run=$(( PRE_S + POST_S + GAP + 45 ))
log "S8 plan: busy tenant with $SEED_ROWS rows moved $SOURCE -> $TARGET under $BUSY_WRITERS following writers + 1 stale writer + 2 neighbours"
log "  variants [$VARIANTS]"
log "  x $REPEATS repeats = $(( n_v * REPEATS )) runs, about $(( n_v * REPEATS * per_run / 60 )) min; results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  rep $r: $(rotate $((r - 1)) $VARIANTS)"; done
  log "DRY_RUN=1: nothing was started or measured"
  exit 0
fi

# ---- 4. Preflight ------------------------------------------------------------------------------------------------
set -a; . "$REPO/infra/compose/.env"; set +a
for c in node jq python3 ss taskset pnpm; do command -v "$c" >/dev/null || die "'$c' not found"; done
ss -ltn "sport = :$MIGRATOR_PORT" | grep -q LISTEN && die "something listens on :$MIGRATOR_PORT (the tenant-migrator from make up?): stop it, it would claim the runs' migrations too"
log "building services/tenant-migrator and its packages (shard-router, pg, ...)"
(cd "$REPO" && pnpm --filter @eventpulse/tenant-migrator build >"$HERE/.build.log" 2>&1) || die "build failed (see $HERE/.build.log)"
rm -f "$HERE/.build.log"
mkdir -p "$OUT/runs"
export TEXTFILE="$TEXTFILE_DIR/ep_s8.prom"
cleanup() { rm -f "$TEXTFILE" "$TEXTFILE.tmp"; }
trap cleanup EXIT
trap 'exit 130' INT TERM

{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)   driver + migrator cpus: $DRIVER_CPUS"
  echo "settings: VARIANTS=[$VARIANTS] REPEATS=$REPEATS SOURCE=$SOURCE TARGET=$TARGET SEED_ROWS=$SEED_ROWS BUSY_WRITERS=$BUSY_WRITERS"
  echo "          WRITER_PAUSE_MS=$WRITER_PAUSE_MS STALE_PAUSE_MS=$STALE_PAUSE_MS NEIGHBOUR_PAUSE_MS=$NEIGHBOUR_PAUSE_MS PRE_S=$PRE_S POST_S=$POST_S"
  echo "          ROWS_PER_S(throttled)=$ROWS_PER_S SAFETY_MS=$SAFETY_MS RESTART_MS=$RESTART_MS TIMEOUT_S=$TIMEOUT_S"
  echo "migrator (driver.mjs): MIGRATION_LEASE_MS=3000 MIGRATION_BATCH=500 CATCHUP_MAX_ROWS=50 CATCHUP_STABLE_MS=500 CUTOVER_MAX_FREEZE_MS=3000 VERIFY_MAX_RETRIES=3"
  echo "shards: $(PGPASSWORD="$POSTGRES_PASSWORD" psql -h localhost -p 6432 -U "$POSTGRES_USER" -d directory -Atc "SELECT string_agg(shard_id || '=' || state, ' ' ORDER BY shard_id) FROM shards" 2>/dev/null || echo '?')"
} > "$OUT/env.txt"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"

# ---- 5. Runs -----------------------------------------------------------------------------------------------------
run_one() {   # run_one <variant> <rep>
  local v=$1 rep=$2 testid="s8-$1-n$2" t0 t1 st=ok
  log "  $testid"
  t0=$(date +%s)
  taskset -c "$DRIVER_CPUS" node "$HERE/driver.mjs" --variant "$v" --rep "$rep" --out "$OUT/runs/$testid.json" --log "$OUT/runs/$testid" \
    2>"$OUT/runs/$testid.driver.log" >/dev/null || st=DRIVER_FAILED
  t1=$(date +%s)
  [ -s "$OUT/runs/$testid.json" ] && st=$(jq -r .verdict "$OUT/runs/$testid.json")
  printf '%s\t%s\t%s\t%s\t%s\n' "$testid" "$v" "$t0" "$t1" "$st" >>"$RUNS_TSV"
  [ -s "$OUT/runs/$testid.json" ] || { log "  WARN: no result for $testid (see $OUT/runs/$testid.driver.log)"; return 0; }
  python3 "$ANALYZE" jsonrow --json "$OUT/runs/$testid.json" --out "$OUT/summary.tsv" || log "  WARN: analyze.py failed for $testid"
  log "    -> $(jq -r '"\(.final_state) lost=\(.lost) dup=\(.duplicated) misrouted=\(.misrouted_after_flip) fenced=\(.fenced_moved) \(.migration_s)s \(.verdict)"' "$OUT/runs/$testid.json")"
}

for rep in $(seq 1 "$REPEATS"); do
  for v in $(rotate $((rep - 1)) $VARIANTS); do run_one "$v" "$rep"; sleep "$GAP"; done
done

[ -s "$OUT/summary.tsv" ] && { echo; python3 "$ANALYZE" table --all "$OUT/summary.tsv"; }
log "done. Zoom Grafana to the windows in $RUNS_TSV (plan_epoch / flip_epoch per run are in summary.tsv)."
