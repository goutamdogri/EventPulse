#!/usr/bin/env bash
# S9 Add and remove a shard: every run is one measured rebalance (tools/rebalance-report) on the dev stack. It seeds
# TENANTS Zipf-sized tenants over s1..s3 and runs ingest + admin load the whole time. The phases are baseline ->
# add-shard s4 (the ring's 1/4 of the tenants move to s4, in batches) -> steady -> drain-shard s4 (every one of
# them moves back) -> after. The drain is interrupted when a third of it has moved; the variant says how:
#   none   no interruption (batches of 5, 2 tenants moving at once)
#   fast   no interruption, batches of 10, 4 at once (the batch size / parallelism trade-off)
#   kill   SIGKILL the migrator, restart it 3 s later (resume = the plan continues on its own)
#   pause  operator pause for DOWN_S, then resume
#   abort  abort the plan (roll back what has not cut over), then a second drain plan finishes the job
# Each run writes the tool's JSON + Markdown report into results/<name>/runs/; this script turns each JSON into one
# summary row (analyze.py jsonrow).
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh
#         VARIANTS="kill" REPEATS=1 TENANTS=30 PHASE_S=15 MAX_ROWS=3000 RESULTS_NAME=s9-trial ./run.sh   trial (~3 min)
#         ./run.sh                                                                                       (~65 min)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="S9"
RESULTS_NAME="${RESULTS_NAME:-s9-$(date +%Y%m%d-%H%M)}"
VARIANTS="${VARIANTS:-none fast kill pause abort}"
REPEATS="${REPEATS:-3}"
TENANTS="${TENANTS:-80}"
PHASE_S="${PHASE_S:-30}"
INGEST_RPS="${INGEST_RPS:-300}"; ADMIN_RPS="${ADMIN_RPS:-50}"
MAX_ROWS="${MAX_ROWS:-20000}"                 # the biggest tenant's alert transitions (Zipf s = 1.1 below it)
INTERRUPT_AT="${INTERRUPT_AT:-0.3333}"; DOWN_S="${DOWN_S:-3}"
TOOL_CPUS="${TOOL_CPUS:-3,9,4,10}"            # the tool, its load generator and the services it starts
GAP="${GAP:-10}"
DRY_RUN="${DRY_RUN:-0}"

declare -A OPTS=(
  [none]="--interrupt none --batch 5 --parallel 2"
  [fast]="--interrupt none --batch 10 --parallel 4"
  [kill]="--interrupt kill --batch 5 --parallel 2"
  [pause]="--interrupt pause --batch 5 --parallel 2"
  [abort]="--interrupt abort --batch 5 --parallel 2"
)

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[s9 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for v in $VARIANTS; do [ -n "${OPTS[$v]+x}" ] || die "unknown variant '$v' (none fast kill pause abort)"; done

# ---- 3. Plan -----------------------------------------------------------------------------------------------------
n_v=$(wc -w <<<"$VARIANTS"); per_run=$(( 3 * PHASE_S + 150 + GAP ))   # 3 hold phases + seeding, add, drain, cleanup
log "S9 plan: $TENANTS tenants on s1..s3, add s4 then drain it, under $INGEST_RPS ingest/s + $ADMIN_RPS admin writes/s; phases of ${PHASE_S}s"
log "  interruption of the drain after ${INTERRUPT_AT} of its tenants moved, down/paused ${DOWN_S}s"
log "  variants [$VARIANTS] x $REPEATS repeats = $(( n_v * REPEATS )) runs, about $(( n_v * REPEATS * per_run / 60 )) min; results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  rep $r: $(rotate $((r - 1)) $VARIANTS)"; done
  for v in $VARIANTS; do log "  $v: rebalance-report ${OPTS[$v]}"; done
  log "DRY_RUN=1: nothing was started or measured"
  exit 0
fi

# ---- 4. Preflight ------------------------------------------------------------------------------------------------
for c in node jq python3 ss taskset pnpm; do command -v "$c" >/dev/null || die "'$c' not found"; done
for p in 8000 8020 8100; do ss -ltn "sport = :$p" | grep -q LISTEN && die ":$p is in use: stop ingest-api / admin-api / tenant-migrator (make down, or kill their .run/*.pid); each run starts its own"; done
log "building the services the tool starts and its packages"
( cd "$REPO" && pnpm --filter @eventpulse/rebalance-report -s build:deps && pnpm --filter @eventpulse/ingest-api --filter @eventpulse/admin-api --filter @eventpulse/tenant-migrator build ) >"$HERE/.build.log" 2>&1 \
  || die "build failed (see $HERE/.build.log)"
rm -f "$HERE/.build.log"
mkdir -p "$OUT/runs"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)   tool cpus: $TOOL_CPUS"
  echo "settings: VARIANTS=[$VARIANTS] REPEATS=$REPEATS TENANTS=$TENANTS PHASE_S=$PHASE_S INGEST_RPS=$INGEST_RPS ADMIN_RPS=$ADMIN_RPS MAX_ROWS=$MAX_ROWS"
  echo "          INTERRUPT_AT=$INTERRUPT_AT DOWN_S=$DOWN_S REBALANCE_GUARDS=${REBALANCE_GUARDS:-<tenant-migrator defaults>}"
  for v in $VARIANTS; do echo "variant $v: ${OPTS[$v]}"; done
} > "$OUT/env.txt"

# One summary row per report: fixed columns (analyze.py refuses rows with different columns)
FLATTEN='
  def ph(n): (.phases | map(select(.phase == n)) | .[0]) // {};
  def plan(k): (.plans | map(select(.kind == k)) );
  (plan("add_shard")[0] // {}) as $a | (plan("drain_shard")[0] // {}) as $d | (plan("drain_shard")[1] // {}) as $d2 |
  ($d.interruption // {}) as $i |
  {testid: $t, phase: "rebalance", variant: $v, tenants: .setup.tenants,
   add_planned: $a.tenants_planned, add_fraction: $a.fraction_moved, add_ring_expected: $a.ring_expected_fraction,
   add_moved: $a.tenants_moved, add_duration_s: $a.duration_s, add_per_tenant_p50_ms: $a.per_tenant_ms.p50,
   add_per_tenant_p99_ms: $a.per_tenant_ms.p99, add_freeze_p99_ms: $a.freeze_ms.p99, add_freeze_max_ms: $a.freeze_ms.max,
   add_rows_moved: $a.rows_moved, add_mib: (($a.bytes_moved_logical // 0) / 1048576 * 100 | round / 100),
   drain_planned: $d.tenants_planned, drain_moved: $d.tenants_moved, drain_aborted: $d.tenants_aborted,
   drain_state: $d.state, drain_duration_s: $d.duration_s, drain_per_tenant_p99_ms: $d.per_tenant_ms.p99,
   drain_freeze_max_ms: $d.freeze_ms.max, drain2_moved: $d2.tenants_moved, drain2_duration_s: $d2.duration_s,
   int_moved_at: $i.at_kill.moved, int_moving_at: ($i.at_kill.moving // [] | length), int_down_ms: $i.down_ms,
   int_next_move_ms: $i.next_move_after_restart_ms, int_done_after_ms: $i.plan_done_after_restart_ms,
   int_moved_while_paused: $i.moved_while_paused, int_rolled_back: $i.rolled_back, int_kept: $i.kept,
   abort_placement_wrong: (if $i.placement_after_abort then ($i.placement_after_abort.wrong_shard + $i.placement_after_abort.on_several_shards + $i.placement_after_abort.on_no_shard) else null end),
   verify_retries: (([.plans[].verify_retries] | add) // 0), cutover_backoffs: (([.plans[].cutover_backoffs] | add) // 0),
   migration_errors: ([.plans[].errors | length] | add),
   placement_right: .placement_check.right,
   placement_wrong: (.placement_check.wrong_shard + .placement_check.on_several_shards + .placement_check.on_no_shard),
   s4_after_add: .tenants_by_shard.after_add.s4,
   admin_p99_base_ms: ph("baseline").admin.p99_ms, admin_p99_add_ms: ph("add_shard").admin.p99_ms,
   admin_p99_drain_ms: ph("drain_shard").admin.p99_ms, admin_max_drain_ms: ph("drain_shard").admin.max_ms,
   admin_err_add: ph("add_shard").admin.error_rate, admin_err_drain: ph("drain_shard").admin.error_rate,
   ingest_p99_base_ms: ph("baseline").ingest.p99_ms, ingest_p99_add_ms: ph("add_shard").ingest.p99_ms,
   ingest_p99_drain_ms: ph("drain_shard").ingest.p99_ms,
   ingest_err_add: ph("add_shard").ingest.error_rate, ingest_err_drain: ph("drain_shard").ingest.error_rate,
   fenced_add: ([ph("add_shard").fenced_writes // {} | .[]] | add), fenced_drain: ([ph("drain_shard").fenced_writes // {} | .[]] | add),
   verdict: $st}'

run_one() {   # run_one <variant> <rep>
  local v=$1 rep=$2 testid="s9-$1-n$2" t0 t1 st=ok
  log "  $testid  (${OPTS[$v]})"
  t0=$(date +%s)
  # shellcheck disable=SC2086
  ( cd "$REPO" && taskset -c "$TOOL_CPUS" node --env-file-if-exists=infra/compose/.env tools/rebalance-report/src/cli.ts \
      --tenants "$TENANTS" --phase-s "$PHASE_S" --ingest-rps "$INGEST_RPS" --admin-rps "$ADMIN_RPS" --max-rows "$MAX_ROWS" \
      --interrupt-at "$INTERRUPT_AT" --down-s "$DOWN_S" ${OPTS[$v]} \
      --out-json "$OUT/runs/$testid.json" --out-md "$OUT/runs/$testid.md" ) >"$OUT/runs/$testid.log" 2>&1 || st=TOOL_FAILED
  t1=$(date +%s)
  [ -s "$OUT/runs/$testid.json" ] || st=NO_REPORT
  if [ "$st" = ok ]; then
    st=$(jq -r 'if (.placement_check.right != .placement_check.tenants) then "PLACEMENT_MISMATCH" else "ok" end' "$OUT/runs/$testid.json")
  fi
  printf '%s\t%s\t%s\t%s\t%s\n' "$testid" "$v" "$t0" "$t1" "$st" >>"$RUNS_TSV"
  if [ -s "$OUT/runs/$testid.json" ]; then
    jq -c --arg t "$testid" --arg v "$v" --arg st "$st" "$FLATTEN" "$OUT/runs/$testid.json" >"$OUT/runs/$testid.row.json"
    python3 "$ANALYZE" jsonrow --json "$OUT/runs/$testid.row.json" --out "$OUT/summary.tsv" || log "  WARN: analyze.py failed for $testid"
    log "    -> $(jq -r '"add \(.add_moved)/\(.tenants) in \(.add_duration_s)s, drain \(.drain_state) \(.drain_moved)+\(.drain2_moved // 0), placement wrong \(.placement_wrong), \(.verdict)"' "$OUT/runs/$testid.row.json")"
  else
    log "    -> $st (see $OUT/runs/$testid.log)"
  fi
}

# ---- 5. Runs -----------------------------------------------------------------------------------------------------
for rep in $(seq 1 "$REPEATS"); do
  for v in $(rotate $((rep - 1)) $VARIANTS); do run_one "$v" "$rep"; sleep "$GAP"; done
done

[ -s "$OUT/summary.tsv" ] && { echo; python3 "$ANALYZE" table --all "$OUT/summary.tsv"; }
log "done. Zoom Grafana to the windows in $RUNS_TSV; each run's Markdown report is in $OUT/runs/."
