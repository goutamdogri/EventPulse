#!/usr/bin/env bash
# I1 Kill pods under load. For every component this runs the chaos runner once (make chaos, chaos/runner): preflight
# (steady state for 120 s), 5 min of 300 events/s through the edge, ONE pod of the component killed 90 s in, the
# recovery wait and the audit (every 202 of the run's tenant in ClickHouse). Every component REPEATS times, the order
# rotated per repeat. After each run it flattens the runner's result JSON (+ k6's summary) into one summary.tsv row.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh                                                      the plan; touches nothing
#         COMPONENTS="ingest-api" REPEATS=1 RESULTS_NAME=i1-trial ./run.sh        trial (~10 min)
#         ./run.sh                                                                the experiment (~4 h)
# Env:    COMPONENTS   which components (default all 8, names below)
#         REPEATS      runs per component (3)
#         KILL_MODE    force (SIGKILL, no grace: a crash; default) | graceful (SIGTERM and the pod's grace period)
#         GAP          seconds between runs (30); the next run's preflight waits for the steady state anyway
#         EP_KUBE_CONTEXT  kube context (k3d-eventpulse); the runner refuses contexts not in CHAOS_CONTEXTS
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="I1"
RESULTS_NAME="${RESULTS_NAME:-i1-$(date +%Y%m%d-%H%M)}"
REPEATS="${REPEATS:-3}"
COMPONENTS="${COMPONENTS:-ingest-api sink-raw processor rule-engine notifier kafka redis postgres}"
KILL_MODE="${KILL_MODE:-force}"
GAP="${GAP:-30}"
DRY_RUN="${DRY_RUN:-0}"
export EP_KUBE_CONTEXT="${EP_KUBE_CONTEXT:-k3d-eventpulse}"
CTX="$EP_KUBE_CONTEXT"
# about 9.5 min a run: 120 s preflight + 300 s load + ~90 s recovery + audit drain + setup (my estimate, not measured)
RUN_S=570

# component -> experiment file in chaos/experiments, and a regex of its pod names (for the "pods ready again" column)
declare -A EXP=( [ingest-api]=I1-pod-kill [sink-raw]=I1-pod-kill-sink-raw [processor]=I1-pod-kill-processor
  [rule-engine]=I1-pod-kill-rule-engine [notifier]=I1-pod-kill-notifier [kafka]=I1-pod-kill-kafka
  [redis]=I1-pod-kill-redis [postgres]=I1-pod-kill-postgres )
declare -A PODS=( [ingest-api]='^ingest-api-' [sink-raw]='^sink-clickhouse-raw-' [processor]='^processor-'
  [rule-engine]='^rule-engine-' [notifier]='^notifier-' [kafka]='^eventpulse-combined-'
  [redis]='^redis(-replica)?-0$' [postgres]='^postgres(-replica)?-0$' )

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY="$OUT/summary.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[i1 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for c in $COMPONENTS; do [ -n "${EXP[$c]:-}" ] || die "unknown component '$c' (one of: ${!EXP[*]})"; done
[[ "$KILL_MODE" =~ ^(force|graceful)$ ]] || die "KILL_MODE is force or graceful, got '$KILL_MODE'"

# ---- 3. Plan -----------------------------------------------------------------------------------------------------
read -ra COMPS <<<"$COMPONENTS"
n_runs=$(( ${#COMPS[@]} * REPEATS ))
log "I1 plan: ${#COMPS[@]} components x $REPEATS repeats = $n_runs runs, about $(( n_runs * (RUN_S + GAP) / 60 )) min; results $OUT"
log "  each run: 300 events/s for 5 min, one pod killed at 90 s ($KILL_MODE); context $CTX"
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  rep $r: $(rotate $((r - 1)) "${COMPS[@]}")"; done
  log "DRY_RUN=1: nothing was started or killed"
  exit 0
fi

# ---- 4. Checks ---------------------------------------------------------------------------------------------------
for c in node jq python3 kubectl k6; do command -v "$c" >/dev/null || die "'$c' not found"; done
K() { kubectl --context "$CTX" "$@"; }
K get ns ep-app ep-data >/dev/null 2>&1 || die "context $CTX does not reach a cluster with ep-app and ep-data (make k8s-up && make k8s-deploy)"
# the chaos lock: another experiment (or a crashed one) holds it -> make chaos-revert-all first
! K -n default get configmap chaos-lock >/dev/null 2>&1 || die "default/chaos-lock exists: another chaos run is active or crashed (make chaos-revert-all)"
mkdir -p "$OUT/runs" "$OUT/specs"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

# Ctrl-C: the chaos runner reverts its own faults on SIGINT (a pod kill has nothing to revert); we only stop it
RUNNER_PID=""
cleanup() { [ -n "$RUNNER_PID" ] && kill -INT "$RUNNER_PID" 2>/dev/null && wait "$RUNNER_PID" 2>/dev/null || true; }
trap cleanup EXIT
trap 'exit 130' INT TERM

{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)   k6: $(k6 version | head -1)   kubectl context: $CTX"
  echo "nodes: $(K get nodes --no-headers 2>/dev/null | awk '{print $1}' | tr '\n' ' ')"
  echo "settings: REPEATS=$REPEATS COMPONENTS=[$COMPONENTS] KILL_MODE=$KILL_MODE GAP=$GAP"
  echo "replicas (ep-app): $(K -n ep-app get deploy -o jsonpath='{range .items[*]}{.metadata.name}={.status.readyReplicas} {end}')"
} > "$OUT/env.txt"

# ---- 5. The current primary (Redis, Postgres): it may have moved since the last run ------------------------------
# Sentinel answers the address the primary announces (its Service name, maybe with the namespace); the first label
# is the StatefulSet name. Postgres: the directory's core_primary marker (the same one scripts/k8s/pg-failover.sh uses).
primary_of() {
  local h
  case "$1" in
    redis)    h=$(K -n ep-data exec redis-sentinel-0 -- redis-cli -p 26379 SENTINEL get-master-addr-by-name ep-main 2>/dev/null | head -1); h=${h%%.*} ;;
    postgres) h=$(K -n ep-data exec pg-directory-0 -c postgres -- sh -c "psql -U \"\$POSTGRES_USER\" -d directory -Atqc \"SELECT node FROM core_primary WHERE cluster = 'core'\"" 2>/dev/null) ;;
  esac
  [[ "$h" =~ ^$1(-replica)?$ ]] || die "could not read the $1 primary (got '$h')"
  echo "$h"
}

# A copy of the component's experiment file for this run: the kill mode, and for Redis / Postgres the current primary.
# Same id and checks (chaos run --file), so the result still lands in chaos/results/<id>/ next to the catalog file.
write_spec() {
  local comp=$1 id=$2 spec="$OUT/specs/$2.yaml" p
  cp "$REPO/chaos/experiments/$id.yaml" "$spec"
  [ "$KILL_MODE" = graceful ] && sed -i 's/force: true/force: false/' "$spec"
  if [ "$comp" = redis ] || [ "$comp" = postgres ]; then
    p=$(primary_of "$comp")
    sed -i "s#app.kubernetes.io/name=$comp\b#app.kubernetes.io/name=$p#g" "$spec"
    log "  $comp primary is $p" >&2
  fi
  echo "$spec"
}

# ---- 6. One row per run: the runner's result + k6's summary, flattened -------------------------------------------
# err_window_s: 5 s samples where the 1 min ingest error ratio was above 0.1 %; ready_back_s: from the kill until as
# many of the component's pods are Ready again as before it (15 s resolution: the record's step).
row_json() {
  local res=$1 k6=$2 comp=$3 rep=$4 testid=$5 pods=$6
  jq -c --slurpfile k "$k6" --arg comp "$comp" --arg rep "$rep" --arg testid "$testid" --arg mode "$KILL_MODE" --arg pods "$pods" '
    def ms: if . == null then null else (sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601 * 1000) end;
    def mx: [.[] | numbers] | if length == 0 then null else max end;
    (.inject_at | ms) as $inj
    | ((.samples[0].steady // {}) | keys | map(select(startswith("lag-")))[0]) as $lagname
    | ($k[0] // {}) as $k6
    | ([.series | to_entries[] | select(.key | startswith("ready_by_pod{")) | (.key | ltrimstr("ready_by_pod") | fromjson) as $m
        | select($m.pod | test($pods)) | .value[]] | group_by(.[0]) | map([.[0][0], (map(.[1]) | add)])) as $ready
    | ([$ready[] | select(.[0] < $inj) | .[1]] | last) as $before
    | ([$ready[] | select(.[0] >= $inj and .[1] < $before)] | first | .[0]) as $dip
    | {
        testid: $testid, component: $comp, kill_mode: $mode, rep: ($rep | tonumber), run: .run,
        victim: ([.timeline[] | select(.kind == "inject") | .detail] | first),
        mttd_s: .mttd_s, detected_by: .detected_by, mttr_s: .mttr_s, impact: .impact,
        ready_back_s: (if $dip == null then null else ([$ready[] | select(.[0] > $dip and .[1] >= $before)] | first | if . == null then null else ((.[0] - $inj) / 1000) end) end),
        err_window_s: ([.samples[] | .steady["ingest-errors-1m"] | numbers | select(. > 0.001)] | length * 5),
        max_err_ratio_1m: ([.samples[] | .steady["ingest-errors-1m"]] | mx),
        lag_group: ($lagname // "" | ltrimstr("lag-")), max_lag: ([.samples[] | .steady[$lagname]] | mx),
        max_p99_ingest_ms: ([.series | to_entries[] | select(.key | startswith("p99{") and contains("ingest-api")) | .value[][1]] | mx | if . == null then null else (. * 1000 | round) end),
        rebalances_peak_1m: ([.series | to_entries[] | select(.key | startswith("rebalances{")) | .value[][1]] | mx),
        alerts_after_inject: ([.alerts[] | select(.startsAt >= $inj) | .name] | unique | join(",")),
        k6_requests: $k6.requests, k6_202: $k6.by_status["202"], k6_503: $k6.by_status["503"],
        k6_other_5xx: $k6.by_status.other_5xx, k6_neterr: $k6.by_status.network_error, k6_429: $k6.by_status["429"],
        k6_dropped: $k6.dropped_iterations, k6_p99_ms: ($k6.latency_ms["p(99)"] // null), k6_max_ms: ($k6.latency_ms.max // null),
        accepted: .audit.accepted, stored: .audit.stored, lost: .audit.lost, duplicates: .audit.duplicates, drained: .audit.drained,
        budget_ingest: .budget["ingest-availability"], reverts_ok: .reverts_ok,
        human_action: (.human_action | length),
        reasons: (.verdict.reasons | join("; ")),
        verdict: .verdict.result
      }' "$res"
}

# ---- 7. Runs -------------------------------------------------------------------------------------------------------
for rep in $(seq 1 "$REPEATS"); do
  for comp in $(rotate $((rep - 1)) "${COMPS[@]}"); do
    id="${EXP[$comp]}"; testid="i1-$comp-$KILL_MODE-n$rep"; st=ok
    log "  $testid ($id)"
    spec=$(write_spec "$comp" "$id")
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
      row_json "$OUT/runs/$testid.json" "$OUT/runs/$testid.k6.json" "$comp" "$rep" "$testid" "${PODS[$comp]}" >"$OUT/runs/$testid.row.json" \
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
log "done. Zoom Grafana to the windows in $RUNS_TSV; each run's record is in $OUT/runs/."
