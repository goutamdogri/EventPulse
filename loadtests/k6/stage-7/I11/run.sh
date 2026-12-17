#!/usr/bin/env bash
# I11 Autoscaling consumers. Each run is one chaos-runner run (make chaos, chaos/runner): a short preflight, 500 events/s
# through the edge, and bursts of processor lag made by pausing the processor (KEDA paused-replicas 0) and resuming it.
# Flap cells (14 min): 4 pauses of 60 s under a values override from 30 s, lagThreshold 10 000 in both; flap-control keeps
# the normal scale-down (300 s stabilization, one pod a minute), flap-fast scales down at once (and polls every 5 s).
# Drain cells (12 min): one 4 min pause, then the processor held at 1, 6 or 8 replicas for 4 min. Every cell REPEATS
# times, the order rotated per repeat; after each run one summary.tsv row: scale events, replicas, rebalances, the time
# each backlog took to drain, throughput, Postgres and ClickHouse pressure, the audit.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh                                             the plan; touches nothing
#         CELLS="flap-fast" REPEATS=1 RESULTS_NAME=i11-trial ./run.sh    trial (~17 min)
#         ./run.sh                                                       the experiment (~4 h 30 min)
# Env:    CELLS      flap-control flap-fast drain-1 drain-6 drain-8 (default all five)
#         REPEATS    runs per cell (3)
#         SETTLE_S   how long to wait before a run for the processor to be back at 1 replica, unpaused, no lag (900:
#                    after drain-8 the normal scale-down takes 300 s + 7 x 60 s)
#         GAP        seconds between runs (20)
#         CHAOS_PREFLIGHT_S  the runner's preflight (60 here)
#         EP_KUBE_CONTEXT    kube context (k3d-eventpulse)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="I11"
RESULTS_NAME="${RESULTS_NAME:-i11-$(date +%Y%m%d-%H%M)}"
REPEATS="${REPEATS:-3}"
CELL_LIST="${CELLS:-flap-control flap-fast drain-1 drain-6 drain-8}"
SETTLE_S="${SETTLE_S:-900}"
GAP="${GAP:-20}"
DRY_RUN="${DRY_RUN:-0}"
export CHAOS_PREFLIGHT_S="${CHAOS_PREFLIGHT_S:-60}"
export EP_KUBE_CONTEXT="${EP_KUBE_CONTEXT:-k3d-eventpulse}"
CTX="$EP_KUBE_CONTEXT"
# my estimate: 60 s preflight + 480 s load + the rollback's rollout + 60 s recovery window + audit drain
RUN_S=1000
FAULT_S=660
exp_of() {
  case "$1" in flap-control) echo I11-flap-control ;; flap-fast) echo I11-keda-flapping ;;
    drain-1) echo I11-drain-1 ;; drain-6) echo I11-drain-6 ;; drain-8) echo I11-drain-8 ;; esac
}
RATE=500
# seconds after inject_at (the first injection: the override at 30 s in the flap cells, the pause at 60 s in the drain
# cells) at which the processor starts consuming again: the 4 resumes, or the drain's scale to N replicas
resumes_of() { case "$1" in flap-*) echo "[120,300,480,660]" ;; *) echo "[245]" ;; esac; }

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY="$OUT/summary.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[i11 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for c in $CELL_LIST; do [ -n "$(exp_of "$c")" ] || die "unknown cell '$c' (flap-control flap-fast drain-1 drain-6 drain-8)"; done

# ---- 3. Plan: every cell per repeat, the order rotated per repeat ------------------------------------------------
read -ra CELLS <<<"$CELL_LIST"
n_runs=$(( ${#CELLS[@]} * REPEATS ))
log "I11 plan: ${#CELLS[@]} cells x $REPEATS repeats = $n_runs runs, about $(( n_runs * (RUN_S + GAP) / 60 )) min; results $OUT"
log "  each run: $RATE events/s; flap cells 14 min (override from 30 s, pauses of 60 s at 90/270/450/630 s), drain cells 12 min (pause 60-300 s, N replicas 305-545 s); preflight ${CHAOS_PREFLIGHT_S}s; plus up to ${SETTLE_S}s settle after scale-ups"
for c in "${CELLS[@]}"; do [ -f "$REPO/chaos/experiments/$(exp_of "$c").yaml" ] || die "missing experiment file for $c"; done
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  rep $r: $(rotate $((r - 1)) "${CELLS[@]}")"; done
  for c in "${CELLS[@]}"; do log "  $c: $(exp_of "$c")"; done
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

# Ctrl-C: the runner reverts on SIGINT (removes the paused-replicas annotation, helm rollback of processor)
RUNNER_PID=""
cleanup() { [ -n "$RUNNER_PID" ] && kill -INT "$RUNNER_PID" 2>/dev/null && wait "$RUNNER_PID" 2>/dev/null || true; }
trap cleanup EXIT
trap 'exit 130' INT TERM

# ---- 5. The normal release: what every run starts from -------------------------------------------------------------
PROM_URL="${PROM_URL:-http://localhost:19090}"
so_of() {
  K -n ep-app get scaledobject processor -o json | jq -c '{min: .spec.minReplicaCount, max: .spec.maxReplicaCount,
    polling: .spec.pollingInterval, cooldown: .spec.cooldownPeriod, lag: .spec.triggers[0].metadata.lagThreshold,
    down: .spec.advanced.horizontalPodAutoscalerConfig.behavior.scaleDown}'
}
paused_of() { K -n ep-app get scaledobject processor -o jsonpath='{.metadata.annotations.autoscaling\.keda\.sh/paused-replicas}'; }
NORMAL_SO=$(so_of)
jq -e '.down.stabilizationWindowSeconds == 300 and (.lag | tonumber) > 10000' <<<"$NORMAL_SO" >/dev/null \
  || die "the processor's ScaledObject is not on its normal settings ($NORMAL_SO): roll back the last override first"
[ -z "$(paused_of)" ] || die "the processor's ScaledObject is paused ($(paused_of)): make chaos-revert-all"
{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)   k6: $(k6 version | head -1)   kubectl context: $CTX   host cpus: $(nproc)"
  echo "settings: REPEATS=$REPEATS CELLS=[$CELL_LIST] SETTLE_S=$SETTLE_S GAP=$GAP CHAOS_PREFLIGHT_S=$CHAOS_PREFLIGHT_S"
  echo "processor ScaledObject (normal): $NORMAL_SO"
  echo "processor resources: $(K -n ep-app get deploy processor -o jsonpath='{.spec.template.spec.containers[0].resources}')"
  echo "events.raw partitions: $(K -n ep-data get kafkatopic events.raw -o jsonpath='{.spec.partitions}' 2>/dev/null || echo '?')"
  echo "helm processor: $(helm --kube-context "$CTX" -n ep-app history processor --max 1 -o json | jq -c '.[0] | {revision, status, app_version}')"
} > "$OUT/env.txt"
# processor lag now (Prometheus; empty if unreachable)
lag_now() {
  curl -sf --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode 'query=sum(kafka_consumergroup_lag{consumergroup="processor"})' \
    | jq -r '.data.result[0].value[1] // empty' 2>/dev/null || true
}
# settled: Helm deployed, the normal ScaledObject, not paused, 1 replica ready, processor lag < 5000
settled() {
  local s l
  s=$(helm --kube-context "$CTX" -n ep-app history processor --max 1 -o json 2>/dev/null | jq -r '.[0].status')
  [ "$s" = deployed ] && [ "$(so_of)" = "$NORMAL_SO" ] && [ -z "$(paused_of)" ] || return 1
  K -n ep-app get deploy processor -o json | jq -e '.status.replicas == 1 and .status.availableReplicas == 1 and (.status.unavailableReplicas // 0) == 0' >/dev/null || return 1
  l=$(lag_now); [ -z "$l" ] || awk -v l="$l" 'BEGIN { exit !(l < 5000) }'
}
wait_settled() {
  local t=0
  until settled; do
    [ "$t" -ge "$SETTLE_S" ] && return 1
    sleep 10; t=$((t + 10))
  done
}

# ---- 6. One row per run --------------------------------------------------------------------------------------------
# Times count from inject_at (the first injection). resumes: when the processor consumes again (seconds after inject_at).
# drain_s: per resume, seconds until processor lag was below 5 000 again (15 s samples; null = not within 170 s, before
# the next pause). scale_events: changes of the processor's replica count (15 s samples), which includes the pauses;
# scale_downs: decreases while not paused. rebalances: increase(...[1m]) samples / 4, an estimate.
row_json() {
  local res=$1 k6=$2 cell=$3 rep=$4 testid=$5 resumes=$6
  jq -c --slurpfile k "$k6" --arg cell "$cell" --arg rep "$rep" --arg testid "$testid" --argjson R "$resumes" --argjson F "$FAULT_S" '
    def ms: if . == null then null else (sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601 * 1000) end;
    def mx: [.[] | numbers] | if length == 0 then null else max end;
    def mn: [.[] | numbers] | if length == 0 then null else min end;
    def med: [.[] | numbers] | sort | if length == 0 then null else .[length / 2 | floor] end;
    def r3: if . == null then null else (. * 1000 | round / 1000) end;
    def msr: if . == null then null else (. * 1000 | round) end;
    {"ingest-errors-1m": 0.001, "edge-errors-1m": 0.001, "lag-processor": 5000, "lag-sink-clickhouse": 50000, "canary-lost": 0} as $lim
    | (.inject_at | ms) as $inj
    | ($k[0] // {}) as $k6
    | (.series | to_entries) as $s
    | def pts($p; $c): [$s[] | select((.key | startswith($p + "{")) and (.key | contains($c))) | .value[]];
      def win($p; $from; $to): [pts($p; "")[] | select(.[0] >= $from and .[0] < $to) | .[1]];
      def during($p): win($p; $inj; $inj + $F * 1000 + 180000);
      def totals($p): [pts($p; "")[] | select(.[0] >= $inj and .[0] < $inj + $F * 1000 + 180000)] | group_by(.[0]) | map(map(.[1]) | add);
      def bad($n): ([.samples[] | select(.t >= $inj) | .steady[$n] | numbers | select(. > $lim[$n])] | length * 5);
    ([pts("proc_replicas"; "")[] | select(.[0] >= $inj and .[0] < $inj + $F * 1000 + 180000)] | sort_by(.[0])) as $rep_s
    | ([pts("lag_processor"; "")[]] | sort_by(.[0])) as $lag
    | ([$R[] as $r | ($inj + $r * 1000) as $t0
        | ([$lag[] | select(.[0] >= $t0 + 15000 and .[0] <= $t0 + 170000 and .[1] < 5000) | .[0]] | first) as $t1
        | if $t1 == null then null else (($t1 - $t0) / 1000 | round) end]) as $drain
    | {
        testid: $testid, cell: $cell, rep: ($rep | tonumber), run: .run,
        replicas_max: ($rep_s | map(.[1]) | mx), hpa_desired_max: (during("hpa_desired") | mx),
        scale_events: ([range(1; $rep_s | length) as $i | select($rep_s[$i][1] != $rep_s[$i - 1][1])] | length),
        scale_downs: ([range(1; $rep_s | length) as $i | select($rep_s[$i][1] < $rep_s[$i - 1][1] and $rep_s[$i][1] > 0)] | length),
        rebalances_est: ((totals("proc_rebalances") | add // 0) / 4 | round),
        drain_s: ($drain | map(if . == null then "-" else tostring end) | join("/")),
        drain_max_s: ($drain | mx), drain_med_s: ($drain | med),
        lag_processor_max: ($lag | map(select(.[0] >= $inj) | .[1]) | mx),
        events_per_s_max: (during("proc_events") | mx | if . == null then null else round end),
        restores: ((during("proc_restores") | add // 0) / 4 | round),
        replayed_per_s_max: (during("proc_replayed") | mx | if . == null then null else round end),
        assigned_pods_max: ([pts("proc_assigned"; "")[] | select(.[0] >= $inj)] | group_by(.[0]) | map(map(select(.[1] > 0)) | length) | mx),
        idle_pods_max: ([pts("proc_assigned"; "")[] | select(.[0] >= $inj)] | group_by(.[0]) | map(map(select(.[1] == 0)) | length) | mx),
        cpu_total_max_m: (totals("proc_cpu") | mx | msr),
        pgb_waiting_max: (during("pgb_waiting") | mx), pgb_server_active_max: (during("pgb_server_active") | mx),
        ch_insert_p99_max_ms: (during("ch_insert_p99") | mx | msr), lag_sink_max: (during("lag_sink") | mx),
        bad_lag_proc_s: bad("lag-processor"), bad_errors_s: bad("ingest-errors-1m"), bad_edge_s: bad("edge-errors-1m"),
        mttd_s: .mttd_s, detected_by: .detected_by, mttr_s: .mttr_s, impact: .impact,
        alerts_after_inject: ([.alerts[] | select(.startsAt >= $inj) | .name] | unique | join(",")),
        alert_slos: ([$s[] | select(.key | startswith("alerts_by_slo{")) | select(any(.value[]; .[0] >= $inj and .[1] > 0))
          | (.key | ltrimstr("alerts_by_slo") | fromjson | "\(.alertname)/\(.slo)")] | unique | join(",")),
        k6_requests: $k6.requests, k6_202: $k6.by_status["202"], k6_503: $k6.by_status["503"],
        k6_other_5xx: $k6.by_status.other_5xx, k6_neterr: $k6.by_status.network_error,
        k6_dropped: $k6.dropped_iterations, k6_p99_ms: ($k6.latency_ms["p(99)"] // null),
        accepted: .audit.accepted, stored: .audit.stored, lost: .audit.lost, duplicates: .audit.duplicates, drained: .audit.drained,
        budget_ingest: .budget["ingest-availability"], budget_freshness: .budget["freshness"],
        reverts_ok: .reverts_ok, human_action: (.human_action | length),
        reasons: (.verdict.reasons | join("; ")),
        verdict: .verdict.result
      }' "$res"
}

# ---- 7. Runs -------------------------------------------------------------------------------------------------------
for rep in $(seq 1 "$REPEATS"); do
  for cell in $(rotate $((rep - 1)) "${CELLS[@]}"); do
    id=$(exp_of "$cell")
    testid="i11-$cell-n$rep"; st=ok
    log "  $testid ($id)"
    if ! wait_settled; then
      log "  REFUSED: processor is not back to normal after ${SETTLE_S} s (helm history, KEDA settings, paused annotation, 1 replica, lag)"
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
      row_json "$OUT/runs/$testid.json" "$OUT/runs/$testid.k6.json" "$cell" "$rep" "$testid" "$(resumes_of "$cell")" >"$OUT/runs/$testid.row.json" \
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
