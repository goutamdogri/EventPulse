#!/usr/bin/env bash
# I9 Probes. Each run is one chaos-runner run (make chaos, chaos/runner): a short preflight, 8 min of load through the
# edge, and at 60 s a Helm values override of ingest-api's probes (a rolling restart) held for 5 min, then helm
# rollback. Cells: an aggressive liveness probe (2 s period, 1 s timeout, 1 failure) at 400 and at 1200 events/s, a
# control at 1200 events/s, no readiness probe, and a 60 s Kafka partition at 150 s with the normal probes vs with
# liveness pointed at /readyz (a dependency-checking liveness probe). Every cell REPEATS times, the order rotated per
# repeat; after each run one summary.tsv row: restarts and when they started, CrashLoopBackOff, probe failures, ready
# pods, errors users saw, recovery, the audit.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh                                                    the plan; touches nothing
#         CELLS="blip-dep-liveness" REPEATS=1 RESULTS_NAME=i9-trial ./run.sh    trial (~11 min)
#         ./run.sh                                                              the experiment (~3 h 30 min)
# Env:    CELLS      live-aggr-400 live-aggr-1200 control-1200 no-readiness blip-normal blip-dep-liveness (default all six)
#         REPEATS    runs per cell (3)
#         SETTLE_S   how long to wait before a run for ingest-api to be back to its normal release (300)
#         GAP        seconds between runs (20)
#         CHAOS_PREFLIGHT_S  the runner's preflight (60 here)
#         EP_KUBE_CONTEXT    kube context (k3d-eventpulse)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="I9"
RESULTS_NAME="${RESULTS_NAME:-i9-$(date +%Y%m%d-%H%M)}"
REPEATS="${REPEATS:-3}"
CELL_LIST="${CELLS:-live-aggr-400 live-aggr-1200 control-1200 no-readiness blip-normal blip-dep-liveness}"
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
  case "$1" in live-aggr-400) echo I9-probe-liveness ;; live-aggr-1200) echo I9-probe-liveness-1200 ;; control-1200) echo I9-control-1200 ;;
    no-readiness) echo I9-probe-no-readiness ;; blip-normal) echo I9-kafka-blip-normal-probes ;; blip-dep-liveness) echo I9-probe-liveness-dependency ;; esac
}
rate_of() { case "$1" in *1200) echo 1200 ;; *) echo 400 ;; esac; }
# the Kafka partition starts 90 s after the override (150 s into the run) and lasts 60 s
BLIP_FROM_S=90; BLIP_S=60

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY="$OUT/summary.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[i9 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for c in $CELL_LIST; do [ -n "$(exp_of "$c")" ] || die "unknown cell '$c' (live-aggr-400 live-aggr-1200 control-1200 no-readiness blip-normal blip-dep-liveness)"; done

# ---- 3. Plan: every cell per repeat, the order rotated per repeat ------------------------------------------------
read -ra CELLS <<<"$CELL_LIST"
n_runs=$(( ${#CELLS[@]} * REPEATS ))
log "I9 plan: ${#CELLS[@]} cells x $REPEATS repeats = $n_runs runs, about $(( n_runs * (RUN_S + GAP) / 60 )) min; results $OUT"
log "  each run: 400 or 1200 events/s for 8 min, the probe override from 60 s for 5 min (blip cells: Kafka cut 150-210 s), then helm rollback; preflight ${CHAOS_PREFLIGHT_S}s"
for c in "${CELLS[@]}"; do [ -f "$REPO/chaos/experiments/$(exp_of "$c").yaml" ] || die "missing experiment file for $c"; done
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  rep $r: $(rotate $((r - 1)) "${CELLS[@]}")"; done
  for c in "${CELLS[@]}"; do log "  $c: $(exp_of "$c"), $(rate_of "$c") events/s"; done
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

# Ctrl-C: the runner reverts on SIGINT (deletes the iptables rules, helm rollback of ingest-api to the revision before)
RUNNER_PID=""
cleanup() { [ -n "$RUNNER_PID" ] && kill -INT "$RUNNER_PID" 2>/dev/null && wait "$RUNNER_PID" 2>/dev/null || true; }
trap cleanup EXIT
trap 'exit 130' INT TERM

# ---- 5. The normal release: what every run starts from -------------------------------------------------------------
res_of() { K -n ep-app get deploy ingest-api -o json | jq -c '.spec.template.spec.containers[0] | {readinessProbe, livenessProbe, startupProbe}'; }
NORMAL_RES=$(res_of)
jq -e '.readinessProbe != null and .livenessProbe.httpGet.path == "/healthz" and .livenessProbe.periodSeconds == 10' <<<"$NORMAL_RES" >/dev/null \
  || die "ingest-api's probes are not the normal ones ($NORMAL_RES): roll back the last override first"
K -n ep-app get hpa ingest-api >/dev/null 2>&1 || die "ingest-api has no HPA: an override is still active (helm -n ep-app rollback ingest-api)"
{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)   k6: $(k6 version | head -1)   kubectl context: $CTX   host cpus: $(nproc)"
  echo "settings: REPEATS=$REPEATS CELLS=[$CELL_LIST] SETTLE_S=$SETTLE_S GAP=$GAP CHAOS_PREFLIGHT_S=$CHAOS_PREFLIGHT_S"
  echo "ingest-api probes (normal): $NORMAL_RES"
  echo "ingest-api resources: $(K -n ep-app get deploy ingest-api -o jsonpath='{.spec.template.spec.containers[0].resources}')"
  echo "ingest-api HPA: $(K -n ep-app get hpa ingest-api -o jsonpath='{.spec.minReplicas}-{.spec.maxReplicas}')"
  echo "helm ingest-api: $(helm --kube-context "$CTX" -n ep-app history ingest-api --max 1 -o json | jq -c '.[0] | {revision, status, app_version}')"
} > "$OUT/env.txt"
# settled: Helm deployed, the normal probes back, the HPA back, every replica updated and available
settled() {
  local s
  s=$(helm --kube-context "$CTX" -n ep-app history ingest-api --max 1 -o json 2>/dev/null | jq -r '.[0].status')
  [ "$s" = deployed ] && [ "$(res_of)" = "$NORMAL_RES" ] || return 1
  K -n ep-app get hpa ingest-api >/dev/null 2>&1 || return 1
  K -n ep-app get deploy ingest-api -o json | jq -e '.status.replicas == .status.updatedReplicas and .status.replicas == .status.availableReplicas and (.status.unavailableReplicas // 0) == 0' >/dev/null
}
wait_settled() {
  local t=0
  until settled; do
    [ "$t" -ge "$SETTLE_S" ] && return 1
    sleep 10; t=$((t + 10))
  done
}

# ---- 6. One row per run --------------------------------------------------------------------------------------------
# Times count from inject_at (the override, 60 s into the run); the blip cells cut Kafka from +BLIP_FROM_S for BLIP_S.
# restarts_new: ingest-api container restarts during the run (all pods, also the ones the rollouts replaced);
# first_restart_s: the first 15 s sample after the override with more restarts than before it. bad_*_s: 5 s runner
# samples with that steady-state check broken. recovered_after_s: MTTR minus the end of the fault (the blip's end in the
# blip cells, the rollback otherwise).
row_json() {
  local res=$1 k6=$2 cell=$3 rep=$4 testid=$5 rate=$6
  jq -c --slurpfile k "$k6" --arg cell "$cell" --arg rep "$rep" --arg testid "$testid" --argjson rate "$rate" \
     --argjson F "$FAULT_S" --argjson BF "$BLIP_FROM_S" --argjson BS "$BLIP_S" '
    def ms: if . == null then null else (sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601 * 1000) end;
    def mx: [.[] | numbers] | if length == 0 then null else max end;
    def mn: [.[] | numbers] | if length == 0 then null else min end;
    def med: [.[] | numbers] | sort | if length == 0 then null else .[length / 2 | floor] end;
    def r3: if . == null then null else (. * 1000 | round / 1000) end;
    def msr: if . == null then null else (. * 1000 | round) end;
    {"ingest-errors-1m": 0.001, "latency-bad-1m": 0.01, "edge-errors-1m": 0.001, "lag-sink-clickhouse": (if $rate > 1000 then 20000 else 5000 end), "canary-lost": 0} as $lim
    | (.inject_at | ms) as $inj
    | ($cell | startswith("blip")) as $blip
    | ($k[0] // {}) as $k6
    | (.series | to_entries) as $s
    | def pts($p; $c): [$s[] | select((.key | startswith($p + "{")) and (.key | contains($c))) | .value[]];
      def win($p; $c; $from; $to): [pts($p; $c)[] | select(.[0] >= $from and .[0] < $to) | .[1]];
      def during($p): win($p; ""; $inj; $inj + $F * 1000 + 120000);
      # the sum over series at each timestamp (restarts summed over pods)
      def total($p): pts($p; "") | group_by(.[0]) | map([.[0][0], (map(.[1]) | add)]);
      def bad($n): ([.samples[] | select(.t >= $inj) | .steady[$n] | numbers | select(. > $lim[$n])] | length * 5);
    (total("ingest_restarts")) as $rt
    | ([$rt[] | select(.[0] < $inj) | .[1]] | last // 0) as $r0
    | ([$rt[] | select(.[0] >= $inj and .[1] > $r0) | .[0]] | first) as $fr
    | ([.samples[] | select(.t >= $inj) | select(.steady | to_entries | any(.value != null and $lim[.key] != null and .value > $lim[.key]))] | first) as $v
    | {
        testid: $testid, cell: $cell, rep: ($rep | tonumber), rate: $rate, run: .run,
        restarts_new: ([$s[] | select(.key | startswith("ingest_restarts{")) | .value | (map(.[1]) | max) - (map(.[1]) | min)] | add // 0),
        first_restart_s: (if $fr == null then null else (($fr - $inj) / 1000 | round) end),
        crashloop_max: (during("crashloop") | mx // 0),
        liveness_fail_per_s_max: (win("probe_failures"; "Liveness"; $inj; $inj + $F * 1000 + 120000) | mx | r3),
        readiness_fail_per_s_max: (win("probe_failures"; "Readiness"; $inj; $inj + $F * 1000 + 120000) | mx | r3),
        ready_min: (during("ingest_ready") | mn), pods_max: (during("ingest_pods") | mx),
        cpu_pod_max_m: (during("ingest_cpu") | mx | msr),
        loop_lag_max_ms: (during("loop_lag_p99") | mx | msr),
        p99_base_ms: (win("ingest_p99"; ""; $inj - 60000; $inj) | med | msr), p99_max_ms: (during("ingest_p99") | mx | msr),
        ingest_5xx_per_s_max: ([$s[] | select((.key | startswith("ingest_by_code{")) and (.key | contains("\"5"))) | .value[] | select(.[0] >= $inj)] | group_by(.[0]) | map(map(.[1]) | add) | mx | r3),
        http503_per_s_max: (during("http_503") | mx | r3),
        edge_5xx_per_s_max: (win("edge_by_class"; "\"5\""; $inj; $inj + $F * 1000 + 120000) | mx | r3),
        visible_after_s: (if $v == null then null else (($v.t - $inj) / 1000 | round) end),
        visible_by: (if $v == null then null else ($v.steady | to_entries | map(select(.value != null and $lim[.key] != null and .value > $lim[.key]) | .key) | join(",")) end),
        bad_errors_s: bad("ingest-errors-1m"), bad_latency_s: bad("latency-bad-1m"), bad_edge_s: bad("edge-errors-1m"),
        max_edge_err_1m: ([.samples[] | .steady["edge-errors-1m"]] | mx | r3),
        mttd_s: .mttd_s, detected_by: .detected_by, mttr_s: .mttr_s, impact: .impact,
        recovered_after_s: (if .mttr_s == null then null else ([.mttr_s - (if $blip then $BF + $BS else $F end), 0] | max) end),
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
    testid="i9-$cell-n$rep"; st=ok
    log "  $testid ($id)"
    if ! wait_settled; then
      log "  REFUSED: ingest-api is not back to its normal release after ${SETTLE_S} s (helm history, probes, HPA)"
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
      row_json "$OUT/runs/$testid.json" "$OUT/runs/$testid.k6.json" "$cell" "$rep" "$testid" "$(rate_of "$cell")" >"$OUT/runs/$testid.row.json" \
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
