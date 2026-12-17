#!/usr/bin/env bash
# I6 A slow, not dead, dependency. Each run is one chaos-runner run (make chaos, chaos/runner): a short preflight, 7 min
# of 300 events/s through the edge, and from 60 s to 300 s one fault: ClickHouse slowed by CPU (8 busy loops in its
# pod), ClickHouse slowed by disk IO (4 O_DIRECT writers on its volume), ClickHouse stopped (the "dead" comparison), or
# the Redis main primary slowed by CPU. Every cell REPEATS times, the order rotated per repeat; after each run one
# summary.tsv row: what the health checks said, how slow each path got, what was detected and when, the audit.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh                                               the plan; touches nothing
#         CELLS="ch-cpu" REPEATS=1 RESULTS_NAME=i6-trial ./run.sh          trial (~11 min)
#         ./run.sh                                                         the experiment (~2 h 20 min)
# Env:    CELLS      ch-cpu ch-io ch-dead redis-cpu (default all four)
#         REPEATS    runs per cell (3)
#         GAP        seconds between runs (20)
#         CHAOS_PREFLIGHT_S  the runner's preflight (60 here)
#         EP_KUBE_CONTEXT    kube context (k3d-eventpulse)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="I6"
RESULTS_NAME="${RESULTS_NAME:-i6-$(date +%Y%m%d-%H%M)}"
REPEATS="${REPEATS:-3}"
CELL_LIST="${CELLS:-ch-cpu ch-io ch-dead redis-cpu}"
GAP="${GAP:-20}"
DRY_RUN="${DRY_RUN:-0}"
export CHAOS_PREFLIGHT_S="${CHAOS_PREFLIGHT_S:-60}"
export EP_KUBE_CONTEXT="${EP_KUBE_CONTEXT:-k3d-eventpulse}"
CTX="$EP_KUBE_CONTEXT"
# about 11 min a run: 60 s preflight + 420 s load + recovery (lag drain, ClickHouse start) + audit drain (my estimate)
RUN_S=660
FAULT_S=240
exp_of() {
  case "$1" in ch-cpu) echo I6-cpu-stress-clickhouse ;; ch-io) echo I6-io-throttle-clickhouse ;;
    ch-dead) echo I6-stop-clickhouse ;; redis-cpu) echo I6-cpu-stress-redis ;; esac
}

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY="$OUT/summary.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[i6 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for c in $CELL_LIST; do [ -n "$(exp_of "$c")" ] || die "unknown cell '$c'"; done

# ---- 3. Plan: every cell per repeat, the order rotated per repeat ------------------------------------------------
read -ra CELLS <<<"$CELL_LIST"
n_runs=$(( ${#CELLS[@]} * REPEATS ))
log "I6 plan: ${#CELLS[@]} cells x $REPEATS repeats = $n_runs runs, about $(( n_runs * (RUN_S + GAP) / 60 )) min; results $OUT"
log "  each run: 300 events/s for 7 min, the fault from 60 s to 300 s; preflight ${CHAOS_PREFLIGHT_S}s; context $CTX"
for c in "${CELLS[@]}"; do [ -f "$REPO/chaos/experiments/$(exp_of "$c").yaml" ] || die "missing experiment file for $c"; done
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  rep $r: $(rotate $((r - 1)) "${CELLS[@]}")"; done
  log "DRY_RUN=1: nothing was started or changed"
  exit 0
fi

# ---- 4. Checks ---------------------------------------------------------------------------------------------------
for c in node jq python3 kubectl k6; do command -v "$c" >/dev/null || die "'$c' not found"; done
K() { kubectl --context "$CTX" "$@"; }
K get ns ep-app ep-data >/dev/null 2>&1 || die "context $CTX does not reach a cluster with ep-app and ep-data (make k8s-up && make k8s-deploy)"
! K -n default get configmap chaos-lock >/dev/null 2>&1 || die "default/chaos-lock exists: another chaos run is active or crashed (make chaos-revert-all)"
mkdir -p "$OUT/runs" "$OUT/specs"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

# Ctrl-C: the runner reverts on SIGINT (kills the busy loops / IO writers, scales ClickHouse back)
RUNNER_PID=""
cleanup() { [ -n "$RUNNER_PID" ] && kill -INT "$RUNNER_PID" 2>/dev/null && wait "$RUNNER_PID" 2>/dev/null || true; }
trap cleanup EXIT
trap 'exit 130' INT TERM

{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)   k6: $(k6 version | head -1)   kubectl context: $CTX"
  echo "settings: REPEATS=$REPEATS CELLS=[$CELL_LIST] GAP=$GAP CHAOS_PREFLIGHT_S=$CHAOS_PREFLIGHT_S"
  echo "host cpus: $(nproc)   clickhouse resources: $(K -n ep-data get sts clickhouse -o jsonpath='{.spec.template.spec.containers[0].resources}')"
  echo "redis resources: $(K -n ep-data get sts redis -o jsonpath='{.spec.template.spec.containers[0].resources}')"
  echo "replicas (ep-app): $(K -n ep-app get deploy -o jsonpath='{range .items[*]}{.metadata.name}={.status.readyReplicas} {end}')"
} > "$OUT/env.txt"

# ---- 5. The current Redis primary (Sentinel); a copy of the cell's file aimed at it ---------------------------------
primary_redis() {
  local h
  h=$(K -n ep-data exec redis-sentinel-0 -- redis-cli -p 26379 SENTINEL get-master-addr-by-name ep-main 2>/dev/null | head -1); h=${h%%.*}
  [[ "$h" =~ ^redis(-replica)?$ ]] || die "could not read the Redis primary from Sentinel (got '$h')"
  echo "$h"
}
spec_of() {
  local cell=$1 id=$2 spec="$OUT/specs/$2.yaml" p
  cp "$REPO/chaos/experiments/$id.yaml" "$spec"
  if [ "$cell" = redis-cpu ]; then
    p=$(primary_redis); sed -i "s#app.kubernetes.io/name=redis\b#app.kubernetes.io/name=$p#g" "$spec"; log "  redis primary is $p" >&2
  fi
  echo "$spec"
}

# ---- 6. One row per run --------------------------------------------------------------------------------------------
# base = the minute before the fault; fault = 60 s after it starts until it ends (FAULT_S); medians of 15 s samples.
# visible_after_s: first runner sample (5 s) after the start with any steady-state check broken = when a user-facing
# number showed it; target_ready_min: min readiness of the target's pods (health checks), during the fault.
row_json() {
  local res=$1 k6=$2 cell=$3 rep=$4 testid=$5
  jq -c --slurpfile k "$k6" --arg cell "$cell" --arg rep "$rep" --arg testid "$testid" --argjson F "$FAULT_S" '
    def ms: if . == null then null else (sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601 * 1000) end;
    def mx: [.[] | numbers] | if length == 0 then null else max end;
    def mn: [.[] | numbers] | if length == 0 then null else min end;
    def med: [.[] | numbers] | sort | if length == 0 then null else .[length / 2 | floor] end;
    def r3: if . == null then null else (. * 1000 | round / 1000) end;
    def msr: if . == null then null else (. * 1000 | round) end;
    {"ingest-errors-1m": 0.001, "ingest-p99-1m": 0.25, "freshness-bad-1m": 0.05, "lag-sink-clickhouse": 5000, "canary-lost": 0} as $lim
    | (.inject_at | ms) as $inj
    | ($k[0] // {}) as $k6
    | (.series | to_entries) as $s
    | def pts($p; $c): [$s[] | select((.key | startswith($p + "{")) and (.key | contains($c))) | .value[]];
      def win($p; $c; $from; $to): [pts($p; $c)[] | select(.[0] >= $from and .[0] < $to) | .[1]];
      def base($p; $c): win($p; $c; $inj - 60000; $inj);
      def fault($p; $c): win($p; $c; $inj + 60000; $inj + $F * 1000);
    (if $cell == "redis-cpu" then "redis" else "clickhouse" end) as $tgt
    | ([.samples[] | select(.t >= $inj) | select(.steady | to_entries | any(.value != null and $lim[.key] != null and .value > $lim[.key]))] | first) as $v
    | {
        testid: $testid, cell: $cell, rep: ($rep | tonumber), run: .run,
        victim: ([.timeline[] | select(.kind == "inject") | .detail] | first),
        visible_after_s: (if $v == null then null else (($v.t - $inj) / 1000 | round) end),
        visible_by: (if $v == null then null else ($v.steady | to_entries | map(select(.value != null and $lim[.key] != null and .value > $lim[.key]) | .key) | join(",")) end),
        mttd_s: .mttd_s, detected_by: .detected_by, mttr_s: .mttr_s, impact: .impact,
        recovered_after_end_s: (if .mttr_s == null then null else ([.mttr_s - $F, 0] | max) end),
        target_ready_min: (win("ready_by_pod"; $tgt; $inj; $inj + $F * 1000) | mn),
        ch_up_min: (win("ch_up"; ""; $inj; $inj + $F * 1000) | mn),
        target_cpu_base: (base("target_cpu"; $tgt) | med | r3), target_cpu_fault: (fault("target_cpu"; $tgt) | med | r3),
        ingest_p99_base_ms: (base("ingest_p99"; "") | med | msr), ingest_p99_fault_ms: (fault("ingest_p99"; "") | med | msr),
        redis_p99_base_ms: (base("redis_p99"; "") | med | msr), redis_p99_fault_ms: (fault("redis_p99"; "") | med | msr),
        redis_errors_per_s_max: (win("redis_errors"; ""; $inj; $inj + $F * 1000) | mx | r3),
        ch_insert_p99_base_s: (base("ch_insert_p99"; "") | med | r3), ch_insert_p99_fault_s: (fault("ch_insert_p99"; "") | med | r3),
        ch_rows_per_s_fault: (fault("ch_rows_per_s"; "") | med | if . == null then null else round end),
        ch_retries_per_s_max: (win("ch_retries"; ""; $inj; $inj + $F * 1000) | mx | r3),
        fresh_p99_base_s: (base("freshness_p99"; "") | med | r3), fresh_p99_fault_s: (fault("freshness_p99"; "") | med | r3),
        fresh_bad_max: (win("freshness_bad"; ""; $inj; $inj + $F * 1000 + 120000) | mx | r3),
        max_lag_sink: ([.samples[] | .steady["lag-sink-clickhouse"]] | mx),
        restarts: ([pts("restarts"; "")[] | .[1]] | mx // 0),
        alerts_after_inject: ([.alerts[] | select(.startsAt >= $inj) | .name] | unique | join(",")),
        alert_slos: ([$s[] | select(.key | startswith("alerts_by_slo{")) | select(any(.value[]; .[0] >= $inj and .[1] > 0))
          | (.key | ltrimstr("alerts_by_slo") | fromjson | "\(.alertname)/\(.slo)")] | unique | join(",")),
        k6_requests: $k6.requests, k6_202: $k6.by_status["202"], k6_503: $k6.by_status["503"],
        k6_other_5xx: $k6.by_status.other_5xx, k6_neterr: $k6.by_status.network_error,
        k6_dropped: $k6.dropped_iterations, k6_p99_ms: ($k6.latency_ms["p(99)"] // null), k6_max_ms: ($k6.latency_ms.max // null),
        accepted: .audit.accepted, stored: .audit.stored, lost: .audit.lost, duplicates: .audit.duplicates, drained: .audit.drained,
        budget_ingest: .budget["ingest-availability"], budget_latency: .budget["ingest-latency"], budget_freshness: .budget.freshness,
        reverts_ok: .reverts_ok, human_action: (.human_action | length),
        reasons: (.verdict.reasons | join("; ")),
        verdict: .verdict.result
      }' "$res"
}

# ---- 7. Runs -------------------------------------------------------------------------------------------------------
for rep in $(seq 1 "$REPEATS"); do
  for cell in $(rotate $((rep - 1)) "${CELLS[@]}"); do
    id=$(exp_of "$cell")
    testid="i6-$cell-n$rep"; st=ok
    log "  $testid ($id)"
    spec=$(spec_of "$cell" "$id")
    t0=$(date +%s)
    # the runner prints "record: chaos/results/<id>/<run>.json" when it wrote a result; its own log goes to stderr
    ( cd "$REPO" && exec node chaos/runner/cli.ts run "$id" --file "$spec" ) >"$OUT/runs/$testid.out" 2>"$OUT/runs/$testid.log" &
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
      row_json "$OUT/runs/$testid.json" "$OUT/runs/$testid.k6.json" "$cell" "$rep" "$testid" >"$OUT/runs/$testid.row.json" \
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
