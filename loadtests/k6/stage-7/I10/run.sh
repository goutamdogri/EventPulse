#!/usr/bin/env bash
# I10 Graceful shutdown. Each run is one chaos-runner run (make chaos, chaos/runner): a short preflight, 300 events/s
# for 8 min through the edge, and at 60 s a Helm values override of ingest-api or processor (a rolling update) held for
# 5 min, then helm rollback. A pod shuts down with its OWN spec, so the changed pods are stopped by two graceful pod
# kills (150 s, 240 s) and by the rollback. Cells: ingest-api control, without preStop, without preStop and drain
# (SHUTDOWN_DEADLINE_MS=1); processor control, without a clean leave (SHUTDOWN_DEADLINE_MS=1). Every cell REPEATS times,
# the order rotated per repeat; after each run one summary.tsv row: failed requests (k6, edge, Envoy resets), p99,
# processor rebalances, unassigned partitions, duplicates skipped, lag, recovery, the audit.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh                                               the plan; touches nothing
#         CELLS="api-no-drain" REPEATS=1 RESULTS_NAME=i10-trial ./run.sh   trial (~12 min)
#         ./run.sh                                                         the experiment (~3 h)
# Env:    CELLS      api-control api-no-prestop api-no-drain proc-control proc-no-leave (default all five)
#         REPEATS    runs per cell (3)
#         SETTLE_S   how long to wait before a run for both releases to be back to normal (300)
#         GAP        seconds between runs (20)
#         CHAOS_PREFLIGHT_S  the runner's preflight (60 here)
#         EP_KUBE_CONTEXT    kube context (k3d-eventpulse)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="I10"
RESULTS_NAME="${RESULTS_NAME:-i10-$(date +%Y%m%d-%H%M)}"
REPEATS="${REPEATS:-3}"
CELL_LIST="${CELLS:-api-control api-no-prestop api-no-drain proc-control proc-no-leave}"
SETTLE_S="${SETTLE_S:-300}"
GAP="${GAP:-20}"
DRY_RUN="${DRY_RUN:-0}"
export CHAOS_PREFLIGHT_S="${CHAOS_PREFLIGHT_S:-60}"
export EP_KUBE_CONTEXT="${EP_KUBE_CONTEXT:-k3d-eventpulse}"
CTX="$EP_KUBE_CONTEXT"
# my estimate: 60 s preflight + 480 s load + the rollback's rollout + 60 s recovery window + audit drain
RUN_S=700
FAULT_S=300
exp_of() {
  case "$1" in api-control) echo I10-control-api ;; api-no-prestop) echo I10-no-prestop-only ;; api-no-drain) echo I10-no-prestop ;;
    proc-control) echo I10-control-processor ;; proc-no-leave) echo I10-processor-no-clean-leave ;; esac
}
target_of() { case "$1" in proc-*) echo processor ;; *) echo ingest-api ;; esac; }
RATE=300
# the two graceful pod kills, seconds after the override (150 s and 240 s into the run)
KILL1_S=90; KILL2_S=180

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY="$OUT/summary.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[i10 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for c in $CELL_LIST; do [ -n "$(exp_of "$c")" ] || die "unknown cell '$c' (api-control api-no-prestop api-no-drain proc-control proc-no-leave)"; done

# ---- 3. Plan: every cell per repeat, the order rotated per repeat ------------------------------------------------
read -ra CELLS <<<"$CELL_LIST"
n_runs=$(( ${#CELLS[@]} * REPEATS ))
log "I10 plan: ${#CELLS[@]} cells x $REPEATS repeats = $n_runs runs, about $(( n_runs * (RUN_S + GAP) / 60 )) min; results $OUT"
log "  each run: $RATE events/s for 8 min, the override from 60 s for 5 min, graceful pod kills at 150 s and 240 s, then helm rollback; preflight ${CHAOS_PREFLIGHT_S}s"
for c in "${CELLS[@]}"; do [ -f "$REPO/chaos/experiments/$(exp_of "$c").yaml" ] || die "missing experiment file for $c"; done
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  rep $r: $(rotate $((r - 1)) "${CELLS[@]}")"; done
  for c in "${CELLS[@]}"; do log "  $c: $(exp_of "$c") on $(target_of "$c")"; done
  log "DRY_RUN=1: nothing was started or changed"
  exit 0
fi

# ---- 4. Checks ---------------------------------------------------------------------------------------------------
for c in node jq python3 kubectl k6 helm; do command -v "$c" >/dev/null || die "'$c' not found"; done
K() { kubectl --context "$CTX" "$@"; }
K get ns ep-app ep-data >/dev/null 2>&1 || die "context $CTX does not reach a cluster with ep-app and ep-data (make k8s-up && make k8s-deploy)"
! K -n default get configmap chaos-lock >/dev/null 2>&1 || die "default/chaos-lock exists: another chaos run is active or crashed (make chaos-revert-all)"
mkdir -p "$OUT/runs"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

# Ctrl-C: the runner reverts on SIGINT (helm rollback of the release to the revision before the override)
RUNNER_PID=""
cleanup() { [ -n "$RUNNER_PID" ] && kill -INT "$RUNNER_PID" 2>/dev/null && wait "$RUNNER_PID" 2>/dev/null || true; }
trap cleanup EXIT
trap 'exit 130' INT TERM

# ---- 5. The normal release: what every run starts from -------------------------------------------------------------
# the shutdown-related spec of a Deployment: preStop, SHUTDOWN_DEADLINE_MS, the chaos annotation, grace period
res_of() {
  K -n ep-app get deploy "$1" -o json | jq -c '.spec.template | {preStop: .spec.containers[0].lifecycle.preStop,
    deadline: ([.spec.containers[0].env[]? | select(.name == "SHUTDOWN_DEADLINE_MS") | .value] | first),
    chaos: .metadata.annotations["chaos-i10"], grace: .spec.terminationGracePeriodSeconds}'
}
NORMAL_API=$(res_of ingest-api); NORMAL_PROC=$(res_of processor)
for n in "$NORMAL_API" "$NORMAL_PROC"; do
  jq -e '.preStop != null and .chaos == null and (.deadline == null or (.deadline | tonumber) > 1000)' <<<"$n" >/dev/null \
    || die "a release is not on its normal shutdown settings ($n): roll back the last override first"
done
{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)   k6: $(k6 version | head -1)   kubectl context: $CTX   host cpus: $(nproc)"
  echo "settings: REPEATS=$REPEATS CELLS=[$CELL_LIST] SETTLE_S=$SETTLE_S GAP=$GAP CHAOS_PREFLIGHT_S=$CHAOS_PREFLIGHT_S"
  echo "ingest-api shutdown (normal): $NORMAL_API   replicas: $(K -n ep-app get deploy ingest-api -o jsonpath='{.spec.replicas}')"
  echo "processor shutdown (normal): $NORMAL_PROC   replicas: $(K -n ep-app get deploy processor -o jsonpath='{.spec.replicas}')"
  echo "processor session timeout: $(K -n ep-app get deploy processor -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="CONSUMER_SESSION_TIMEOUT_MS")].value}') (empty = the 30000 default)"
  for r in ingest-api processor; do
    echo "helm $r: $(helm --kube-context "$CTX" -n ep-app history "$r" --max 1 -o json | jq -c '.[0] | {revision, status, app_version}')"
  done
} > "$OUT/env.txt"
# settled: both releases Helm deployed, the normal shutdown spec back, every replica updated and available
settled() {
  local r s
  for r in ingest-api processor; do
    s=$(helm --kube-context "$CTX" -n ep-app history "$r" --max 1 -o json 2>/dev/null | jq -r '.[0].status')
    [ "$s" = deployed ] || return 1
    K -n ep-app get deploy "$r" -o json | jq -e '.status.replicas == .status.updatedReplicas and .status.replicas == .status.availableReplicas and (.status.unavailableReplicas // 0) == 0' >/dev/null || return 1
  done
  [ "$(res_of ingest-api)" = "$NORMAL_API" ] && [ "$(res_of processor)" = "$NORMAL_PROC" ]
}
wait_settled() {
  local t=0
  until settled; do
    [ "$t" -ge "$SETTLE_S" ] && return 1
    sleep 10; t=$((t + 10))
  done
}

# ---- 6. One row per run --------------------------------------------------------------------------------------------
# Times count from inject_at (the override, 60 s into the run). The changed pods stop at the kills (+KILL1_S, +KILL2_S)
# and at the rollback (+FAULT_S). bad_*_s: 5 s runner samples with that steady-state check broken. unassigned_s: 15 s
# samples where the processor group's live members held fewer than its 6 partitions. dup_est: processor duplicates
# skipped, summed from the 1 min rate samples (x 15 s), an estimate. recovered_after_s: MTTR minus the rollback.
row_json() {
  local res=$1 k6=$2 cell=$3 rep=$4 testid=$5 target=$6
  jq -c --slurpfile k "$k6" --arg cell "$cell" --arg rep "$rep" --arg testid "$testid" --arg target "$target" \
     --argjson F "$FAULT_S" --argjson K1 "$KILL1_S" --argjson K2 "$KILL2_S" '
    def ms: if . == null then null else (sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601 * 1000) end;
    def mx: [.[] | numbers] | if length == 0 then null else max end;
    def mn: [.[] | numbers] | if length == 0 then null else min end;
    def med: [.[] | numbers] | sort | if length == 0 then null else .[length / 2 | floor] end;
    def r3: if . == null then null else (. * 1000 | round / 1000) end;
    def msr: if . == null then null else (. * 1000 | round) end;
    {"ingest-errors-1m": 0.001, "latency-bad-1m": 0.01, "edge-errors-1m": 0.001, "lag-processor": 5000, "lag-sink-clickhouse": 5000, "canary-lost": 0} as $lim
    | (.inject_at | ms) as $inj
    | ($k[0] // {}) as $k6
    | (.series | to_entries) as $s
    | def pts($p; $c): [$s[] | select((.key | startswith($p + "{")) and (.key | contains($c))) | .value[]];
      def win($p; $c; $from; $to): [pts($p; $c)[] | select(.[0] >= $from and .[0] < $to) | .[1]];
      def during($p): win($p; ""; $inj; $inj + $F * 1000 + 120000);
      # the sum over series at each timestamp, from the override on
      def totals($p; $c): [pts($p; $c)[] | select(.[0] >= $inj and .[0] < $inj + $F * 1000 + 120000)] | group_by(.[0]) | map(map(.[1]) | add);
      def bad($n): ([.samples[] | select(.t >= $inj) | .steady[$n] | numbers | select(. > $lim[$n])] | length * 5);
    ([.samples[] | select(.t >= $inj) | select(.steady | to_entries | any(.value != null and $lim[.key] != null and .value > $lim[.key]))] | first) as $v
    | {
        testid: $testid, cell: $cell, rep: ($rep | tonumber), target: $target, run: .run,
        k6_failed: (($k6.requests // 0) - ($k6.by_status["202"] // 0) - ($k6.by_status["429"] // 0)),
        edge_5xx_per_s_max: (win("edge_by_class"; "\"5\""; $inj; $inj + $F * 1000 + 120000) | mx | r3),
        ingest_5xx_per_s_max: (totals("ingest_by_code"; "\"5") | mx | r3),
        upstream_reset_per_s_max: (during("upstream_reset") | mx | r3),
        connect_fail_per_s_max: (during("upstream_connect_fail") | mx | r3),
        retry_per_s_max: (during("upstream_retry") | mx | r3),
        http503_per_s_max: (totals("http_503"; "") | mx | r3),
        p99_base_ms: (win("ingest_p99"; ""; $inj - 60000; $inj) | med | msr), p99_max_ms: (during("ingest_p99") | mx | msr),
        target_ready_min: (during("target_ready") | mn), target_pods_max: (during("target_pods") | mx),
        rebalances_per_min_max: (totals("proc_rebalances"; "") | mx | if . == null then null else round end),
        assigned_min: (during("proc_assigned") | mn),
        unassigned_s: ([during("proc_assigned")[] | numbers | select(. < 6)] | length * 15),
        dup_est: ([during("proc_duplicates")[] | numbers] | add // 0 | . * 15 | round),
        lag_processor_max: (during("lag_processor") | mx), lag_sink_max: (during("lag_sink") | mx),
        visible_after_s: (if $v == null then null else (($v.t - $inj) / 1000 | round) end),
        visible_by: (if $v == null then null else ($v.steady | to_entries | map(select(.value != null and $lim[.key] != null and .value > $lim[.key]) | .key) | join(",")) end),
        bad_errors_s: bad("ingest-errors-1m"), bad_latency_s: bad("latency-bad-1m"), bad_edge_s: bad("edge-errors-1m"),
        bad_lag_proc_s: bad("lag-processor"),
        mttd_s: .mttd_s, detected_by: .detected_by, mttr_s: .mttr_s, impact: .impact,
        recovered_after_s: (if .mttr_s == null then null else ([.mttr_s - $F, 0] | max) end),
        alerts_after_inject: ([.alerts[] | select(.startsAt >= $inj) | .name] | unique | join(",")),
        alert_slos: ([$s[] | select(.key | startswith("alerts_by_slo{")) | select(any(.value[]; .[0] >= $inj and .[1] > 0))
          | (.key | ltrimstr("alerts_by_slo") | fromjson | "\(.alertname)/\(.slo)")] | unique | join(",")),
        k6_requests: $k6.requests, k6_202: $k6.by_status["202"], k6_503: $k6.by_status["503"],
        k6_other_5xx: $k6.by_status.other_5xx, k6_neterr: $k6.by_status.network_error, k6_429: $k6.by_status["429"],
        k6_dropped: $k6.dropped_iterations, k6_p99_ms: ($k6.latency_ms["p(99)"] // null), k6_max_ms: ($k6.latency_ms.max // null),
        accepted: .audit.accepted, stored: .audit.stored, lost: .audit.lost, duplicates: .audit.duplicates, drained: .audit.drained,
        budget_ingest: .budget["ingest-availability"], budget_latency: .budget["ingest-latency"],
        reverts_ok: .reverts_ok, human_action: (.human_action | length),
        reasons: (.verdict.reasons | join("; ")),
        verdict: .verdict.result
      }' "$res"
}

# ---- 7. Runs -------------------------------------------------------------------------------------------------------
for rep in $(seq 1 "$REPEATS"); do
  for cell in $(rotate $((rep - 1)) "${CELLS[@]}"); do
    id=$(exp_of "$cell")
    testid="i10-$cell-n$rep"; st=ok
    log "  $testid ($id)"
    if ! wait_settled; then
      log "  REFUSED: ingest-api or processor is not back to its normal release after ${SETTLE_S} s (helm history, shutdown spec, replicas)"
      record "$testid" "chaos" "$(date +%s)" "$(date +%s)" "REFUSED_NOT_SETTLED"; continue
    fi
    t0=$(date +%s)
    # the runner prints "record: chaos/results/<id>/<run>.json" when it wrote a result; its own log goes to stderr
    ( cd "$REPO" && exec node chaos/runner/cli.ts run "$id" ) >"$OUT/runs/$testid.out" 2>"$OUT/runs/$testid.log" &
    RUNNER_PID=$!
    wait "$RUNNER_PID" || st="RUNNER_EXIT_$?"
    RUNNER_PID=""
    t1=$(date +%s)
    res=$(sed -n 's/^ *record: //p' "$OUT/runs/$testid.out" | tail -1)
    if [ -n "$res" ] && [ -s "$REPO/$res" ]; then
      cp "$REPO/$res" "$OUT/runs/$testid.json"
      run=$(jq -r .run "$OUT/runs/$testid.json")
      k6sum="$REPO/.run/chaos/$run/k6-load.json"
      [ -s "$k6sum" ] && cp "$k6sum" "$OUT/runs/$testid.k6.json" || echo '{}' >"$OUT/runs/$testid.k6.json"
      [ "$st" = ok ] && st=$(jq -r .verdict.result "$OUT/runs/$testid.json")
      row_json "$OUT/runs/$testid.json" "$OUT/runs/$testid.k6.json" "$cell" "$rep" "$testid" "$(target_of "$cell")" >"$OUT/runs/$testid.row.json" \
        && python3 "$ANALYZE" jsonrow --json "$OUT/runs/$testid.row.json" --out "$SUMMARY" \
        || log "  WARN: could not build the row for $testid"
    else
      log "  WARN: no result for $testid (the runner refused or crashed: see $OUT/runs/$testid.log)"
    fi
    record "$testid" "chaos" "$t0" "$t1" "$st"
    log "  $testid: $st"
    sleep "$GAP"
  done
done

[ -s "$SUMMARY" ] && python3 "$ANALYZE" table --all "$SUMMARY"
log "done. Zoom Grafana to the windows in $RUNS_TSV."
