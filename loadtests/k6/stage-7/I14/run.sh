#!/usr/bin/env bash
# I14 Alert styles. Each run is one chaos-runner run (make chaos, chaos/runner): a short preflight, 300 events/s through
# the edge for 20 min, the cause-based alert rules (chaos/alert-styles/cause.yaml: CPU, memory, lag, restarts,
# throttling, replicas; severity none, routed nowhere) loaded at 30 s next to the SLO burn-rate alerts, and at 3 min the
# cell's fault: none (quiet), a busy processor pod (cpu-busy), the processor paused 5 min (lag-pause), or 100 ms between
# ingest-api and Kafka for 12 min (slow-ingest). Every cell REPEATS times, the order rotated per repeat; after each run
# one summary.tsv row: which cause alerts and which pages fired and when, how long cause alerts were firing, and what
# users got (errors, latency-bad, freshness-bad), so each alert can be judged actionable or noise.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh                                               the plan; touches nothing
#         CELLS="slow-ingest" REPEATS=1 RESULTS_NAME=i14-trial ./run.sh    trial (~26 min)
#         ./run.sh                                                         the experiment (~5 h 30 min)
# Env:    CELLS      quiet cpu-busy lag-pause slow-ingest (default all four)
#         REPEATS    runs per cell (3)
#         SETTLE_S   how long to wait before a run for no page-level burn alert to be firing, the latency 5 min ratio
#                    under 1 %, no cause rules left and the processor unpaused (900)
#         GAP        seconds between runs (20)
#         CHAOS_PREFLIGHT_S  the runner's preflight (60 here)
#         PROM_URL   Prometheus for the settle checks (http://localhost:19090)
#         EP_KUBE_CONTEXT    kube context (k3d-eventpulse)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="I14"
RESULTS_NAME="${RESULTS_NAME:-i14-$(date +%Y%m%d-%H%M)}"
REPEATS="${REPEATS:-3}"
CELL_LIST="${CELLS:-quiet cpu-busy lag-pause slow-ingest}"
SETTLE_S="${SETTLE_S:-900}"
GAP="${GAP:-20}"
DRY_RUN="${DRY_RUN:-0}"
export CHAOS_PREFLIGHT_S="${CHAOS_PREFLIGHT_S:-60}"
export EP_KUBE_CONTEXT="${EP_KUBE_CONTEXT:-k3d-eventpulse}"
CTX="$EP_KUBE_CONTEXT"
# my estimate: 60 s preflight + 480 s load + the rollback's rollout + 60 s recovery window + audit drain
RUN_S=1560
FAULT_S=1170
exp_of() {
  case "$1" in quiet) echo I14-alert-styles ;; cpu-busy) echo I14-alert-styles-cpu-busy ;;
    lag-pause) echo I14-alert-styles-lag-pause ;; slow-ingest) echo I14-alert-styles-slow-ingest ;; esac
}
# the fault starts this long after inject_at (the rules at 30 s, the fault at 3 min) and lasts (s)
FAULT_FROM_S=150
fault_len() { case "$1" in cpu-busy) echo 360 ;; lag-pause) echo 300 ;; slow-ingest) echo 720 ;; *) echo 0 ;; esac; }

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY="$OUT/summary.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[i14 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for c in $CELL_LIST; do [ -n "$(exp_of "$c")" ] || die "unknown cell '$c' (quiet cpu-busy lag-pause slow-ingest)"; done

# ---- 3. Plan: every cell per repeat, the order rotated per repeat ------------------------------------------------
read -ra CELLS <<<"$CELL_LIST"
n_runs=$(( ${#CELLS[@]} * REPEATS ))
log "I14 plan: ${#CELLS[@]} cells x $REPEATS repeats = $n_runs runs, about $(( n_runs * (RUN_S + GAP) / 60 )) min; results $OUT"
log "  each run: 300 events/s for 20 min, the cause rules from 30 s, the fault from 3 min; preflight ${CHAOS_PREFLIGHT_S}s; plus up to ${SETTLE_S}s for page-level burn alerts to clear"
for c in "${CELLS[@]}"; do [ -f "$REPO/chaos/experiments/$(exp_of "$c").yaml" ] || die "missing experiment file for $c"; done
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  rep $r: $(rotate $((r - 1)) "${CELLS[@]}")"; done
  for c in "${CELLS[@]}"; do log "  $c: $(exp_of "$c"), fault $(fault_len "$c") s"; done
  log "DRY_RUN=1: nothing was started or changed"
  exit 0
fi

# ---- 4. Checks ---------------------------------------------------------------------------------------------------
for c in node jq python3 kubectl k6 curl; do command -v "$c" >/dev/null || die "'$c' not found"; done
K() { kubectl --context "$CTX" "$@"; }
K get ns ep-app ep-data >/dev/null 2>&1 || die "context $CTX does not reach a cluster with ep-app and ep-data (make k8s-up && make k8s-deploy)"
! K -n default get configmap chaos-lock >/dev/null 2>&1 || die "default/chaos-lock exists: another chaos run is active or crashed (make chaos-revert-all)"
mkdir -p "$OUT/runs"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

# Ctrl-C: the runner reverts on SIGINT (deletes the cause rules, ends the fault)
RUNNER_PID=""
cleanup() { [ -n "$RUNNER_PID" ] && kill -INT "$RUNNER_PID" 2>/dev/null && wait "$RUNNER_PID" 2>/dev/null || true; }
trap cleanup EXIT
trap 'exit 130' INT TERM

# ---- 5. The starting point --------------------------------------------------------------------------------------
PROM_URL="${PROM_URL:-http://localhost:19090}"
# one number from Prometheus ("" if unreachable or empty)
q1() { curl -sf --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode "query=$1" | jq -r '.data.result[0].value[1] // empty' 2>/dev/null || true; }
paused_of() { K -n ep-app get scaledobject processor -o jsonpath='{.metadata.annotations.autoscaling\.keda\.sh/paused-replicas}' 2>/dev/null || true; }
[ -n "$(q1 'vector(1)')" ] || die "Prometheus does not answer at $PROM_URL (the k3d mapping 19090 -> NodePort 30909, or set PROM_URL)"
! K -n ep-observability get prometheusrule chaos-cause-alerts >/dev/null 2>&1 || die "the cause rules are still loaded (a crashed run): make chaos-revert-all"
{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)   k6: $(k6 version | head -1)   kubectl context: $CTX   host cpus: $(nproc)"
  echo "settings: REPEATS=$REPEATS CELLS=[$CELL_LIST] SETTLE_S=$SETTLE_S GAP=$GAP CHAOS_PREFLIGHT_S=$CHAOS_PREFLIGHT_S"
  echo "cause rules: $(grep -c '^ *- alert:' "$REPO/chaos/alert-styles/cause.yaml") in chaos/alert-styles/cause.yaml ($(git -C "$REPO" log -1 --format=%h -- chaos/alert-styles/cause.yaml))"
  echo "burn-rate alerts loaded: $(q1 'count(count by (alertname, slo) (ALERTS{alertname=~"ErrorBudget.*"}))') firing/pending now; latency 1h ratio $(q1 'slo:sli_error:ratio_rate1h{slo="ingest-latency"}')"
} > "$OUT/env.txt"
# settled: no page-level burn alert firing, the latency 5 min ratio under 1 %, no cause rules left, processor unpaused
settled() {
  local f l
  ! K -n ep-observability get prometheusrule chaos-cause-alerts >/dev/null 2>&1 || return 1
  [ -z "$(paused_of)" ] || return 1
  f=$(q1 'count(ALERTS{alertstate="firing",severity="page",alertname=~"ErrorBudget.*"}) or vector(0)')
  l=$(q1 'slo:sli_error:ratio_rate5m{slo="ingest-latency"}')
  [ "${f:-0}" = 0 ] && { [ -z "$l" ] || awk -v l="$l" 'BEGIN { exit !(l < 0.01) }'; }
}
wait_settled() {
  local t=0
  until settled; do
    [ "$t" -ge "$SETTLE_S" ] && return 1
    sleep 10; t=$((t + 10))
  done
}

# ---- 6. One row per run --------------------------------------------------------------------------------------------
# Times count from the fault's start (inject_at + FAULT_FROM_S; the quiet cell has none, the same clock is used).
# carried: alerts already firing in the first minute after inject_at (from earlier runs' windows); they are left out of
# the rest. cause_fired / pages / tickets: alert names (with slo) that fired during the run; *_first_s: the first one.
# cause_alert_min: minutes of cause alerts firing, summed over alerts (15 s samples): the noise a person would get.
# User impact: 5 s runner samples with that check broken (errors, latency-bad, freshness-bad), k6 failures.
row_json() {
  local res=$1 k6=$2 cell=$3 rep=$4 testid=$5 flen=$6
  jq -c --slurpfile k "$k6" --arg cell "$cell" --arg rep "$rep" --arg testid "$testid" --argjson FL "$flen" \
     --argjson FF "$FAULT_FROM_S" --argjson F "$FAULT_S" '
    def ms: if . == null then null else (sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601 * 1000) end;
    def mx: [.[] | numbers] | if length == 0 then null else max end;
    def r3: if . == null then null else (. * 1000 | round / 1000) end;
    {"ingest-errors-1m": 0.001, "latency-bad-1m": 0.01, "freshness-bad-1m": 0.01, "canary-lost": 0} as $lim
    | (.inject_at | ms) as $inj | ($inj + $FF * 1000) as $f0
    | ($k[0] // {}) as $k6
    | (.series | to_entries) as $s
    | def pts($p): [$s[] | select(.key | startswith($p + "{")) | .value[]];
      def during($p): [pts($p)[] | select(.[0] >= $inj and .[0] < $inj + $F * 1000) | .[1]];
      def bad($n): ([.samples[] | select(.t >= $inj) | .steady[$n] | numbers | select(. > $lim[$n])] | length * 5);
    ([$s[] | select(.key | startswith("alerts_by_style{")) | {l: (.key | ltrimstr("alerts_by_style") | fromjson),
        on: [.value[] | select(.[1] > 0 and .[0] >= $inj) | .[0]]} | select(.on | length > 0)
      | . + {name: (.l.alertname + (if .l.slo then "/" + .l.slo else "" end)), carried: (.on[0] < $inj + 60000)}]) as $al
    | ([$al[] | select(.carried | not)]) as $new
    | ([$new[] | select(.l.style == "cause")]) as $cause
    | ([$new[] | select(.l.severity == "page")]) as $page
    | ([$new[] | select(.l.severity == "ticket")]) as $ticket
    | def first_s($xs): ([$xs[] | .on[0]] | min | if . == null then null else ((. - $f0) / 1000 | round) end);
    (bad("ingest-errors-1m")) as $be | (bad("latency-bad-1m")) as $bl | (bad("freshness-bad-1m")) as $bf
    | {
        testid: $testid, cell: $cell, rep: ($rep | tonumber), fault_s: $FL, run: .run,
        carried: ([$al[] | select(.carried) | .name] | unique | join(",")),
        cause_fired: ([$cause[] | .name] | unique | join(",")), cause_n: ([$cause[] | .name] | unique | length),
        cause_first_s: first_s($cause), cause_alert_min: (([$cause[] | .on | length] | add // 0) * 15 / 60 | round),
        pages: ([$page[] | .name] | unique | join(",")), page_first_s: first_s($page),
        tickets: ([$ticket[] | .name] | unique | join(",")),
        bad_errors_s: $be, bad_latency_s: $bl, bad_freshness_s: $bf,
        user_hurt: (($be + $bl + $bf) >= 60),
        latency_bad_1h_max: (during("latency_bad_1h") | mx | r3), freshness_bad_1h_max: (during("freshness_bad_1h") | mx | r3),
        latency_bad_5m_max: (during("latency_bad_5m") | mx | r3), freshness_bad_5m_max: (during("freshness_bad_5m") | mx | r3),
        p99_max_ms: (during("ingest_p99") | mx | if . == null then null else (. * 1000 | round) end),
        processor_cpu_max: (during("processor_cpu") | mx | r3), lag_processor_max: (during("lag_processor") | mx),
        k6_requests: $k6.requests, k6_202: $k6.by_status["202"], k6_dropped: $k6.dropped_iterations, k6_p99_ms: ($k6.latency_ms["p(99)"] // null),
        accepted: .audit.accepted, stored: .audit.stored, lost: .audit.lost, duplicates: .audit.duplicates,
        budget_latency: .budget["ingest-latency"], budget_freshness: .budget["freshness"],
        reverts_ok: .reverts_ok, human_action: (.human_action | length),
        reasons: (.verdict.reasons | join("; ")),
        verdict: .verdict.result
      }' "$res"
}

# ---- 7. Runs -------------------------------------------------------------------------------------------------------
for rep in $(seq 1 "$REPEATS"); do
  for cell in $(rotate $((rep - 1)) "${CELLS[@]}"); do
    id=$(exp_of "$cell")
    testid="i14-$cell-n$rep"; st=ok
    log "  $testid ($id)"
    if ! wait_settled; then
      log "  REFUSED: not settled after ${SETTLE_S} s (a page-level burn alert firing, latency 5 min ratio >= 1 %, cause rules left, or the processor paused)"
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
      row_json "$OUT/runs/$testid.json" "$OUT/runs/$testid.k6.json" "$cell" "$rep" "$testid" "$(fault_len "$cell")" >"$OUT/runs/$testid.row.json" \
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
