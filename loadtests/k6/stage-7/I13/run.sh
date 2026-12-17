#!/usr/bin/env bash
# I13 Infrastructure drift. CLOUD ONLY: against cloud-test made by `make cloud-up` (billed by the hour). Each run is one
# chaos-runner run (make chaos, chaos/runner) of 10 min with the fault at 1 min: a tag added by hand to the k3s server
# (managed by Terraform) or to a node of an autoscaling group (not managed), or `terraform apply -replace` of the spot
# nodes' launch template killed after 5 s or 20 s. Around it this script runs `terraform plan`: before (must be clean),
# 1 min after the fault (what Terraform sees), after the runner's revert, and, when the state is locked or not clean,
# after its own repair (force-unlock + apply, FORCE_UNLOCK=1). Every cell REPEATS times, the order rotated per repeat;
# after each run one summary.tsv row: drift seen, changes planned, lock errors, unlocks and repairs, launch templates
# left over, plan times, the runner's revert.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh                                                 the plan; touches nothing
#         CELLS="drift-server" REPEATS=1 RESULTS_NAME=i13-trial ./run.sh     trial (~15 min, billed)
#         ./run.sh                                                           the experiment (~3 h, billed)
# Env:    CELLS        drift-server drift-agent interrupt-5s interrupt-20s (default all four)
#         REPEATS      runs per cell (3)
#         FORCE_UNLOCK 1 = when a plan fails on a stale lock, force-unlock it and apply to completion, recorded in the
#                      row (the runbook's manual step, automated so the runs can go on); 0 = stop and leave it to me (1)
#         GAP          seconds between runs (30)
#         CHAOS_PREFLIGHT_S  the runner's preflight (60 here)
#         EP_KUBE_CONTEXT    kube context (eventpulse-cloud-test)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="I13"
RESULTS_NAME="${RESULTS_NAME:-i13-$(date +%Y%m%d-%H%M)}"
REPEATS="${REPEATS:-3}"
CELL_LIST="${CELLS:-drift-server drift-agent interrupt-5s interrupt-20s}"
FORCE_UNLOCK="${FORCE_UNLOCK:-1}"
GAP="${GAP:-30}"
DRY_RUN="${DRY_RUN:-0}"
export CHAOS_PREFLIGHT_S="${CHAOS_PREFLIGHT_S:-60}"
export EP_KUBE_CONTEXT="${EP_KUBE_CONTEXT:-eventpulse-cloud-test}"
CTX="$EP_KUBE_CONTEXT"
TF_ENV=cloud-test
# my estimate: a clean plan before (~60 s) + 60 s preflight + 600 s run + revert + 2-3 plans (~60 s each)
RUN_S=900
# the plan "during" starts this long after the runner: preflight + the fault at 1 min + 60 s
DURING_AFTER_S=$(( CHAOS_PREFLIGHT_S + 120 ))
exp_of() {
  case "$1" in drift-server) echo I13-terraform-drift ;; drift-agent) echo I13-terraform-drift-agent ;;
    interrupt-5s) echo I13-terraform-interrupt-5s ;; interrupt-20s) echo I13-terraform-interrupt-20s ;; esac
}

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY="$OUT/summary.tsv"
TF_DIR="$REPO/deploy/terraform/envs/$TF_ENV"
REGION=$(sed -n 's/^region *= *"\(.*\)"/\1/p' "$TF_DIR/terraform.tfvars")

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[i13 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for c in $CELL_LIST; do [ -n "$(exp_of "$c")" ] || die "unknown cell '$c' (drift-server drift-agent interrupt-5s interrupt-20s)"; done

# ---- 3. Plan: every cell per repeat, the order rotated per repeat ------------------------------------------------
read -ra CELLS <<<"$CELL_LIST"
n_runs=$(( ${#CELLS[@]} * REPEATS ))
log "I13 plan: ${#CELLS[@]} cells x $REPEATS repeats = $n_runs runs, about $(( n_runs * (RUN_S + GAP) / 60 )) min of cloud-test ($REGION, billed); results $OUT"
log "  each run: terraform plan (clean), the runner (10 min, fault at 1 min), plan ${DURING_AFTER_S}s after the start, plan after the revert, repair if needed (FORCE_UNLOCK=$FORCE_UNLOCK)"
for c in "${CELLS[@]}"; do [ -f "$REPO/chaos/experiments/$(exp_of "$c").yaml" ] || die "missing experiment file for $c"; done
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  rep $r: $(rotate $((r - 1)) "${CELLS[@]}")"; done
  for c in "${CELLS[@]}"; do log "  $c: $(exp_of "$c")"; done
  log "DRY_RUN=1: nothing was started or changed"
  exit 0
fi

# ---- 4. Checks ---------------------------------------------------------------------------------------------------
for c in node jq python3 kubectl terraform aws; do command -v "$c" >/dev/null || die "'$c' not found"; done
K() { kubectl --context "$CTX" "$@"; }
TF() { terraform -chdir="$TF_DIR" "$@"; }
[ -n "$REGION" ] || die "no region in $TF_DIR/terraform.tfvars"
K get ns ep-app >/dev/null 2>&1 || die "context $CTX does not reach cloud-test (make cloud-up first)"
[ -d "$TF_DIR/.terraform" ] || die "$TF_DIR is not initialised (make cloud-up does terraform init -backend-config=backend.hcl)"
aws sts get-caller-identity >/dev/null 2>&1 || die "no AWS credentials in this shell"
! K -n default get configmap chaos-lock >/dev/null 2>&1 || die "default/chaos-lock exists: another chaos run is active or crashed (make chaos-revert-all)"
mkdir -p "$OUT/runs"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

# Ctrl-C: the runner reverts on SIGINT (the tag removed / terraform apply to completion)
RUNNER_PID=""
cleanup() { [ -n "$RUNNER_PID" ] && kill -INT "$RUNNER_PID" 2>/dev/null && wait "$RUNNER_PID" 2>/dev/null || true; }
trap cleanup EXIT
trap 'exit 130' INT TERM

# ---- 5. Terraform: a plan as one JSON summary --------------------------------------------------------------------
# plan <file> <phase>: terraform plan -json (no lock wait) to <file>.jsonl; prints {phase, exit, s, drift, drift_addr,
# add, change, remove, lock_error, lock_id, error}. exit 0 = clean, 2 = changes, 1 = error.
plan() {
  local f=$1 phase=$2 t0 rc=0
  t0=$(date +%s)
  TF plan -input=false -no-color -json -detailed-exitcode -lock-timeout=0s >"$f.jsonl" 2>"$f.err" || rc=$?
  jq -s -c --arg phase "$phase" --argjson rc "$rc" --argjson s "$(( $(date +%s) - t0 ))" '
    [.[] | select(.type == "diagnostic" and .diagnostic.severity == "error") | .diagnostic] as $errs
    | ([$errs[] | select(.summary | test("state lock"; "i"))] | first) as $lock
    | ([.[] | select(.type == "change_summary") | .changes] | last // {}) as $cs
    | {phase: $phase, exit: $rc, s: $s,
       drift: ([.[] | select(.type == "resource_drift")] | length),
       drift_addr: ([.[] | select(.type == "resource_drift") | .change.resource.addr] | join(",")),
       add: ($cs.add // 0), change: ($cs.change // 0), remove: ($cs.remove // 0),
       lock_error: ($lock != null),
       lock_id: (if $lock == null then null else ($lock.detail | capture("ID:\\s+(?<id>[0-9a-f-]+)").id? // null) end),
       error: ([$errs[] | .summary] | join("; "))}' "$f.jsonl" 2>/dev/null \
    || jq -nc --arg phase "$phase" --argjson rc "$rc" --arg e "$(head -c 300 "$f.err")" '{phase: $phase, exit: $rc, error: $e}'
}
# launch templates of the environment (a leftover after a killed -replace)
lt_count() {
  aws ec2 describe-launch-templates --region "$REGION" --filters "Name=tag:env,Values=$TF_ENV" --query 'length(LaunchTemplates)' --output text 2>/dev/null || echo null
}
# repair: force-unlock a stale lock (FORCE_UNLOCK=1), then apply to completion; prints {unlocked, applied, apply_exit}
repair() {
  local p=$1 base=$2 unlocked=false applied=false arc=null id
  id=$(jq -r '.lock_id // empty' <<<"$p")
  if [ "$(jq -r .lock_error <<<"$p")" = true ] && [ -n "$id" ]; then
    TF force-unlock -force "$id" >"$base.unlock.log" 2>&1 && unlocked=true
  fi
  if [ "$(jq -r .exit <<<"$p")" != 0 ]; then
    arc=0; TF apply -auto-approve -input=false -no-color >"$base.apply.log" 2>&1 || arc=$?
    applied=true
  fi
  jq -nc --argjson u "$unlocked" --argjson a "$applied" --argjson rc "$arc" '{unlocked: $u, applied: $a, apply_exit: $rc}'
}
{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)   terraform: $(terraform version -json | jq -r .terraform_version)   aws: $(aws --version 2>&1)"
  echo "settings: REPEATS=$REPEATS CELLS=[$CELL_LIST] FORCE_UNLOCK=$FORCE_UNLOCK GAP=$GAP CHAOS_PREFLIGHT_S=$CHAOS_PREFLIGHT_S"
  echo "environment: $TF_ENV in $REGION, kube context $CTX"
  echo "instances: $(aws ec2 describe-instances --region "$REGION" --filters "Name=tag:env,Values=$TF_ENV" Name=instance-state-name,Values=running --query 'Reservations[].Instances[].[Tags[?Key==`role`]|[0].Value, InstanceType]' --output text | sort | uniq -c | tr '\n' ';')"
  echo "launch templates: $(lt_count)"
} > "$OUT/env.txt"

# ---- 6. One row per run --------------------------------------------------------------------------------------------
# The plans: before (must be clean), during (DURING_AFTER_S after the runner started: 1 min after the fault), after (the
# runner's revert done), final (after run.sh's repair, only when "after" was not clean). drift_seen: the plan during
# showed a resource_drift; changes_during: what it would have done; human_needed: "after" was not clean (a person would
# have had to unlock or apply).
row_json() {
  local res=$1 cell=$2 rep=$3 testid=$4 plans=$5 rep_json=$6 lt0=$7 lt1=$8
  jq -c --slurpfile p "$plans" --argjson r "$rep_json" --arg cell "$cell" --arg rep "$rep" --arg testid "$testid" \
     --arg lt0 "$lt0" --arg lt1 "$lt1" '
    def ph($n): ([$p[0][] | select(.phase == $n)] | first // {});
    ph("before") as $b | ph("during") as $d | ph("after") as $a | ph("final") as $f
    | {
        testid: $testid, cell: $cell, rep: ($rep | tonumber), run: .run,
        before_exit: $b.exit,
        during_exit: $d.exit, drift_seen: (($d.drift // 0) > 0), drift_addr: $d.drift_addr,
        changes_during: "\($d.add // 0)+/\($d.change // 0)~/\($d.remove // 0)-",
        lock_error_during: ($d.lock_error // false), plan_during_s: $d.s,
        after_exit: $a.exit, lock_error_after: ($a.lock_error // false), changes_after: "\($a.add // 0)+/\($a.change // 0)~/\($a.remove // 0)-",
        human_needed: (($a.exit // 1) != 0),
        unlocked: $r.unlocked, repaired: $r.applied, repair_apply_exit: $r.apply_exit,
        final_exit: (if $f == {} then $a.exit else $f.exit end),
        launch_templates_before: ($lt0 | tonumber? // null), launch_templates_after: ($lt1 | tonumber? // null),
        errors: ([$d.error, $a.error, $f.error] | map(select(. != null and . != "")) | join(" | ") | .[0:200]),
        inject_result: ([.timeline[]? | select(.kind | test("^(inject|revert)")) | "\(.kind): \(.detail)"] | join("; ") | .[0:200]),
        reverts_ok: .reverts_ok, human_action: (.human_action | length),
        canary_lost_max: ([.series | to_entries[] | select(.key | startswith("canary_lost{")) | .value[][1]] | max // null),
        reasons: (.verdict.reasons | join("; ")),
        verdict: .verdict.result
      }' "$res"
}

# ---- 7. Runs -------------------------------------------------------------------------------------------------------
for rep in $(seq 1 "$REPEATS"); do
  for cell in $(rotate $((rep - 1)) "${CELLS[@]}"); do
    id=$(exp_of "$cell")
    testid="i13-$cell-n$rep"; st=ok; base="$OUT/runs/$testid"
    log "  $testid ($id)"
    pb=$(plan "$base.plan-before" before)
    if [ "$(jq -r .exit <<<"$pb")" != 0 ]; then
      log "  REFUSED: the plan before is not clean ($(jq -c '{exit, drift, add, change, remove, error}' <<<"$pb")): fix cloud-test first"
      record "$testid" "chaos" "$(date +%s)" "$(date +%s)" "REFUSED_NOT_CLEAN"; continue
    fi
    lt0=$(lt_count)
    t0=$(date +%s)
    # the runner prints "record: chaos/results/<id>/<run>.json" when it wrote a result; its own log goes to stderr
    ( cd "$REPO" && exec node chaos/runner/cli.ts run "$id" ) >"$base.out" 2>"$base.log" &
    RUNNER_PID=$!
    sleep "$DURING_AFTER_S"
    pd=$(plan "$base.plan-during" during)
    log "  plan during: $(jq -c '{exit, drift, drift_addr, add, change, remove, lock_error}' <<<"$pd")"
    wait "$RUNNER_PID" || st="RUNNER_EXIT_$?"
    RUNNER_PID=""
    pa=$(plan "$base.plan-after" after)
    log "  plan after the revert: $(jq -c '{exit, add, change, remove, lock_error}' <<<"$pa")"
    rj='{"unlocked":false,"applied":false,"apply_exit":null}'; pf=""
    if [ "$(jq -r .exit <<<"$pa")" != 0 ]; then
      if [ "$FORCE_UNLOCK" = 1 ]; then
        rj=$(repair "$pa" "$base"); pf=$(plan "$base.plan-final" final)
        log "  repaired: $rj; plan final: $(jq -c '{exit, add, change, remove}' <<<"$pf")"
      else
        log "  NOT CLEAN after the revert and FORCE_UNLOCK=0: stopping here (unlock / apply by hand, then rerun)"
      fi
    fi
    lt1=$(lt_count)
    t1=$(date +%s)
    printf '%s\n' "$pb" "$pd" "$pa" ${pf:+"$pf"} | jq -s . >"$base.plans.json"
    res=$(sed -n 's/^ *record: //p' "$base.out" | tail -1)
    if [ -n "$res" ] && [ -s "$REPO/$res" ]; then
      cp "$REPO/$res" "$base.json"
      [ "$st" = ok ] && st=$(jq -r .verdict.result "$base.json")
    else
      log "  WARN: no result for $testid (the runner refused or crashed: see $base.log)"
      echo '{"timeline":[],"series":{},"human_action":[],"verdict":{"reasons":[],"result":null}}' >"$base.json"
    fi
    row_json "$base.json" "$cell" "$rep" "$testid" "$base.plans.json" "$rj" "$lt0" "$lt1" >"$base.row.json" \
      && python3 "$ANALYZE" jsonrow --json "$base.row.json" --out "$SUMMARY" \
      || log "  WARN: could not build the row for $testid"
    record "$testid" "chaos" "$t0" "$t1" "$st"
    log "  $testid: $st"
    if [ "$(jq -r .exit <<<"$pa")" != 0 ] && [ "$FORCE_UNLOCK" != 1 ]; then exit 1; fi
    sleep "$GAP"
  done
done

[ -s "$SUMMARY" ] && python3 "$ANALYZE" table --all "$SUMMARY"
log "done. Remember make cloud-down when finished: cloud-test is billed by the hour."
