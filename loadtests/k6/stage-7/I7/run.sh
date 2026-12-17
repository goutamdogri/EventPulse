#!/usr/bin/env bash
# I7 Bad deploy. Each run is one chaos-runner run (make chaos, chaos/runner): a short preflight, 300 events/s through the
# edge, and at 60 s a deliberately bad ingest-api build (EP_BAD_MODE, step 7b) shipped through the real pipeline,
# scripts/k8s/deploy.sh (60 s baseline, rollout watcher, smoke, 180 s bake, automatic rollback). Modes: crashloop,
# notready, slow (+80 ms), errors (5 % 500s), leak (2 KiB per event, 20 min runs). The bad images are built once at the
# start (BUILD=0 reuses them). Every mode REPEATS times, the order rotated per repeat; after each run one summary.tsv
# row: which layer stopped the build, when, how long users were exposed, and the pipeline's own record (deploy.json).
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh                                               the plan; touches nothing
#         MODES="slow" REPEATS=1 RESULTS_NAME=i7-trial ./run.sh            trial (~13 min + the build)
#         ./run.sh                                                         the experiment (~4 h)
# Env:    MODES      crashloop notready slow errors leak (default all five)
#         REPEATS    runs per mode (3)
#         BUILD      1 = build and push the bad images first (0 = they are already in the k3d registry)
#         SETTLE_S   how long to wait before a run for ingest-api to be back on the good version (300)
#         GAP        seconds between runs (20)
#         CHAOS_PREFLIGHT_S  the runner's preflight (60 here)
#         EP_KUBE_CONTEXT    kube context (k3d-eventpulse)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="I7"
RESULTS_NAME="${RESULTS_NAME:-i7-$(date +%Y%m%d-%H%M)}"
REPEATS="${REPEATS:-3}"
CELL_LIST="${MODES:-crashloop notready slow errors leak}"
BUILD="${BUILD:-1}"
SETTLE_S="${SETTLE_S:-300}"
GAP="${GAP:-20}"
DRY_RUN="${DRY_RUN:-0}"
export CHAOS_PREFLIGHT_S="${CHAOS_PREFLIGHT_S:-60}"
export EP_KUBE_CONTEXT="${EP_KUBE_CONTEXT:-k3d-eventpulse}"
CTX="$EP_KUBE_CONTEXT"
# my estimates: 60 s preflight + load (9 min, leak 20 min) + 60 s recovery window + audit drain + revert
run_s() { [ "$1" = leak ] && echo 1440 || echo 780; }
exp_of() {
  case "$1" in slow) echo I7-deploy-bad ;; crashloop|notready|errors|leak) echo "I7-deploy-bad-$1" ;; esac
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
log() { printf '[i7 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for c in $CELL_LIST; do [ -n "$(exp_of "$c")" ] || die "unknown mode '$c' (crashloop notready slow errors leak)"; done

# ---- 3. Plan: every mode per repeat, the order rotated per repeat ------------------------------------------------
read -ra CELLS <<<"$CELL_LIST"
n_runs=$(( ${#CELLS[@]} * REPEATS ))
tot=0; for c in "${CELLS[@]}"; do tot=$(( tot + REPEATS * ($(run_s "$c") + GAP) )); done
log "I7 plan: ${#CELLS[@]} modes x $REPEATS repeats = $n_runs runs, about $(( tot / 60 )) min$([ "$BUILD" = 1 ] && echo ' + building the images'); results $OUT"
log "  each run: 300 events/s (9 min, leak 20 min), the bad build shipped through deploy.sh at 60 s; preflight ${CHAOS_PREFLIGHT_S}s"
for c in "${CELLS[@]}"; do [ -f "$REPO/chaos/experiments/$(exp_of "$c").yaml" ] || die "missing experiment file for $c"; done
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  rep $r: $(rotate $((r - 1)) "${CELLS[@]}")"; done
  log "DRY_RUN=1: nothing was built, started or changed"
  exit 0
fi

# ---- 4. Checks ---------------------------------------------------------------------------------------------------
for c in node jq python3 kubectl k6 helm docker; do command -v "$c" >/dev/null || die "'$c' not found"; done
K() { kubectl --context "$CTX" "$@"; }
K get ns ep-app ep-data >/dev/null 2>&1 || die "context $CTX does not reach a cluster with ep-app and ep-data (make k8s-up && make k8s-deploy)"
! K -n default get configmap chaos-lock >/dev/null 2>&1 || die "default/chaos-lock exists: another chaos run is active or crashed (make chaos-revert-all)"
mkdir -p "$OUT/runs"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

# Ctrl-C: the runner reverts on SIGINT (helm rollback of ingest-api to the revision before the bad deploy)
RUNNER_PID=""
cleanup() { [ -n "$RUNNER_PID" ] && kill -INT "$RUNNER_PID" 2>/dev/null && wait "$RUNNER_PID" 2>/dev/null || true; }
trap cleanup EXIT
trap 'exit 130' INT TERM

# ---- 5. The good version, the bad images, and waiting until ingest-api is back on the good version ----------------
image_tag() { K -n ep-app get deploy ingest-api -o jsonpath='{.spec.template.spec.containers[0].image}' | sed 's/@sha256:.*$//; s/.*://'; }
CURRENT=$(image_tag)
case "$CURRENT" in *-bad-*) die "ingest-api runs a bad build ($CURRENT): roll it back first (helm -n ep-app rollback ingest-api)" ;; esac

{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)   k6: $(k6 version | head -1)   kubectl context: $CTX"
  echo "settings: REPEATS=$REPEATS MODES=[$CELL_LIST] BUILD=$BUILD SETTLE_S=$SETTLE_S GAP=$GAP CHAOS_PREFLIGHT_S=$CHAOS_PREFLIGHT_S"
  echo "good version: $CURRENT"
  echo "ingest-api resources: $(K -n ep-app get deploy ingest-api -o jsonpath='{.spec.template.spec.containers[0].resources}')"
  echo "ingest-api strategy: $(K -n ep-app get deploy ingest-api -o jsonpath='{.spec.strategy}')"
  echo "ingest-api NODE_OPTIONS: $(K -n ep-app get deploy ingest-api -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="NODE_OPTIONS")].value}')"
  echo "helm ingest-api: $(helm --kube-context "$CTX" -n ep-app history ingest-api --max 1 -o json | jq -c '.[0] | {revision, status, app_version}')"
} > "$OUT/env.txt"

if [ "$BUILD" = 1 ]; then
  for m in "${CELLS[@]}"; do
    log "  building ingest-api $CURRENT-bad-$m (pushed to the k3d registry only)"
    ( cd "$REPO" && MODE=$m CURRENT=$CURRENT RUN="i7-build-$RESULTS_NAME" SKIP_BUILD=0 EP_KUBE_CONTEXT=$CTX bash chaos/injectors/deploy-bad.sh build ) \
      >"$OUT/build-$m.log" 2>&1 || die "build of the $m image failed: $OUT/build-$m.log"
  done
fi
# settled: Helm deployed, the Deployment on the good tag, every replica updated and available, no deploy.sh still running
settled() {
  local s
  s=$(helm --kube-context "$CTX" -n ep-app history ingest-api --max 1 -o json 2>/dev/null | jq -r '.[0].status')
  [ "$s" = deployed ] && [ "$(image_tag)" = "$CURRENT" ] || return 1
  K -n ep-app get deploy ingest-api -o json | jq -e '.status.replicas == .status.updatedReplicas and .status.replicas == .status.availableReplicas and (.status.unavailableReplicas // 0) == 0' >/dev/null || return 1
  ! pgrep -f "scripts/k8s/deploy.sh" >/dev/null
}
wait_settled() {
  local t=0
  until settled; do
    [ "$t" -ge "$SETTLE_S" ] && return 1
    sleep 10; t=$((t + 10))
  done
}

# ---- 6. One row per run --------------------------------------------------------------------------------------------
# Times count from inject_at (deploy.sh starts then, with its own 60 s baseline). bad_*_s: 5 s runner samples with that
# steady-state check broken (how long users were exposed, as each check sees it). new_version_*: the first and last
# 15 s sample where an ingest-api pod reported the bad version (ep_build_info). oom_after_s: the first sample after the
# deploy with an OOMKilled last termination. restarts_new: ingest-api container restarts during the run.
row_json() {
  local res=$1 k6=$2 cell=$3 rep=$4 testid=$5 dep=$6
  jq -c --slurpfile k "$k6" --slurpfile d "$dep" --arg cell "$cell" --arg rep "$rep" --arg testid "$testid" '
    def ms: if . == null then null else (sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601 * 1000) end;
    def mx: [.[] | numbers] | if length == 0 then null else max end;
    def mn: [.[] | numbers] | if length == 0 then null else min end;
    def r3: if . == null then null else (. * 1000 | round / 1000) end;
    {"ingest-errors-1m": 0.001, "latency-bad-1m": 0.01, "edge-errors-1m": 0.001, "lag-sink-clickhouse": 5000, "canary-lost": 0} as $lim
    | (.inject_at | ms) as $inj
    | ($k[0] // {}) as $k6
    | ($d[0] // {}) as $dp
    | (.series | to_entries) as $s
    | def pts($p; $c): [$s[] | select((.key | startswith($p + "{")) and (.key | contains($c))) | .value[]];
      def after($p; $c): [pts($p; $c)[] | select(.[0] >= $inj)];
      def bad($n): ([.samples[] | select(.t >= $inj) | .steady[$n] | numbers | select(. > $lim[$n])] | length * 5);
      def secs: if . == null then null else ((. - $inj) / 1000 | round) end;
    ([$s[] | select(.key | startswith("ingest_versions{")) | select(.key | contains("-bad-")) | .value[] | select(.[1] > 0) | .[0]] | sort) as $bv
    | ([.samples[] | select(.t >= $inj) | select(.steady | to_entries | any(.value != null and $lim[.key] != null and .value > $lim[.key]))] | first) as $v
    | {
        testid: $testid, mode: $cell, rep: ($rep | tonumber), run: .run,
        pipeline_result: $dp.result, pipeline_detect: ($dp.detected.reason // null),
        pipeline_detect_s: ($dp.detected.seconds_after_upgrade_start // null), pipeline_rollback_s: $dp.rollback_s,
        pipeline_total_s: $dp.total_s, upgrade_s: ($dp.phases.upgrade_s // null), bake: ($dp.phases.bake // null),
        new_version_first_s: ($bv | first | secs), new_version_last_s: ($bv | last | secs),
        visible_after_s: (if $v == null then null else (($v.t - $inj) / 1000 | round) end),
        visible_by: (if $v == null then null else ($v.steady | to_entries | map(select(.value != null and $lim[.key] != null and .value > $lim[.key]) | .key) | join(",")) end),
        bad_errors_s: bad("ingest-errors-1m"), bad_latency_s: bad("latency-bad-1m"), bad_edge_s: bad("edge-errors-1m"),
        max_err_1m: ([.samples[] | .steady["ingest-errors-1m"]] | mx | r3), max_latency_bad_1m: ([.samples[] | .steady["latency-bad-1m"]] | mx | r3),
        max_edge_err_1m: ([.samples[] | .steady["edge-errors-1m"]] | mx | r3),
        p99_max_ms: (after("ingest_p99"; "") | map(.[1]) | mx | if . == null then null else (. * 1000 | round) end),
        ingest_ready_min: (after("ingest_ready"; "") | map(.[1]) | mn),
        restarts_new: ([$s[] | select(.key | startswith("ingest_restarts{")) | .value | (map(.[1]) | max) - (map(.[1]) | min)] | add // 0),
        oom_after_s: ([after("ingest_oom"; "")[] | select(.[1] > 0) | .[0]] | min | secs),
        mem_peak_mb: (after("ingest_memory"; "") | map(.[1]) | mx | if . == null then null else (. / 1048576 | round) end),
        mttd_s: .mttd_s, detected_by: .detected_by, mttr_s: .mttr_s, impact: .impact,
        alerts_after_inject: ([.alerts[] | select(.startsAt >= $inj) | .name] | unique | join(",")),
        alert_slos: ([$s[] | select(.key | startswith("alerts_by_slo{")) | select(any(.value[]; .[0] >= $inj and .[1] > 0))
          | (.key | ltrimstr("alerts_by_slo") | fromjson | "\(.alertname)/\(.slo)")] | unique | join(",")),
        k6_requests: $k6.requests, k6_202: $k6.by_status["202"], k6_503: $k6.by_status["503"],
        k6_other_5xx: $k6.by_status.other_5xx, k6_neterr: $k6.by_status.network_error,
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
    testid="i7-$cell-n$rep"; st=ok
    log "  $testid ($id)"
    if ! wait_settled; then
      log "  REFUSED: ingest-api is not back on $CURRENT after ${SETTLE_S} s (helm history, pods)"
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
      # the pipeline's record and log (deploy.sh may still be finishing its rollback: up to 2 min)
      dj="$REPO/.run/chaos/$run/deploy/deploy.json"
      for _ in $(seq 24); do [ -s "$dj" ] && break; sleep 5; done
      [ -s "$dj" ] && cp "$dj" "$OUT/runs/$testid.deploy.json" || echo '{}' >"$OUT/runs/$testid.deploy.json"
      cp "$REPO/.run/chaos/$run/deploy-bad.log" "$OUT/runs/$testid.deploy.log" 2>/dev/null || true
      [ "$st" = ok ] && st=$(jq -r .verdict.result "$OUT/runs/$testid.json")
      row_json "$OUT/runs/$testid.json" "$OUT/runs/$testid.k6.json" "$cell" "$rep" "$testid" "$OUT/runs/$testid.deploy.json" >"$OUT/runs/$testid.row.json" \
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
