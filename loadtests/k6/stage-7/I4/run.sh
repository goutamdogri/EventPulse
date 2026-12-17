#!/usr/bin/env bash
# I4 Network partition. Each run is one chaos-runner run (make chaos, chaos/runner): a short preflight, 5 min of 300
# events/s through the edge, and from 60 s to 240 s an iptables partition (both ways) between source pods and one
# dependency: ingest-api <-> Kafka with DROP (black hole) or REJECT (refused at once), processor <-> PgBouncer and
# rule-engine <-> PgBouncer with DROP. Every cell REPEATS times, the order rotated per repeat; after each run one
# summary.tsv row: edge 503s and how fast they came, ingest readiness and memory, lag, recovery after the heal, audit.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh                                                the plan; touches nothing
#         CELLS="kafka-drop" REPEATS=1 RESULTS_NAME=i4-trial ./run.sh       trial (~9 min)
#         ./run.sh                                                          the experiment (~2 h)
# Env:    CELLS      kafka-drop kafka-reject processor-pg rule-engine-pg (default all four)
#         REPEATS    runs per cell (3)
#         GAP        seconds between runs (20)
#         CHAOS_PREFLIGHT_S  the runner's preflight (60 here instead of 120: removing the iptables rules leaves nothing
#                    behind, and the next preflight still needs a clean edge, lag and canary)
#         EP_KUBE_CONTEXT    kube context (k3d-eventpulse)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="I4"
RESULTS_NAME="${RESULTS_NAME:-i4-$(date +%Y%m%d-%H%M)}"
REPEATS="${REPEATS:-3}"
CELL_LIST="${CELLS:-kafka-drop kafka-reject processor-pg rule-engine-pg}"
GAP="${GAP:-20}"
DRY_RUN="${DRY_RUN:-0}"
export CHAOS_PREFLIGHT_S="${CHAOS_PREFLIGHT_S:-60}"
export EP_KUBE_CONTEXT="${EP_KUBE_CONTEXT:-k3d-eventpulse}"
CTX="$EP_KUBE_CONTEXT"
# about 9.5 min a run: 60 s preflight + 300 s load + recovery (lag drain) + audit drain + setup (my estimate)
RUN_S=570
# the experiment file of a cell (chaos/experiments); I4-net-partition-kafka is the catalog's original (DROP)
exp_of() {
  case "$1" in kafka-drop) echo I4-net-partition-kafka ;; kafka-reject) echo I4-net-partition-kafka-reject ;;
    processor-pg) echo I4-net-partition-processor-pg ;; rule-engine-pg) echo I4-net-partition-rule-engine-pg ;; esac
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
log() { printf '[i4 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for c in $CELL_LIST; do [ -n "$(exp_of "$c")" ] || die "unknown cell '$c'"; done

# ---- 3. Plan: every cell per repeat, the order rotated per repeat ------------------------------------------------
read -ra CELLS <<<"$CELL_LIST"
n_runs=$(( ${#CELLS[@]} * REPEATS ))
log "I4 plan: ${#CELLS[@]} cells x $REPEATS repeats = $n_runs runs, about $(( n_runs * (RUN_S + GAP) / 60 )) min; results $OUT"
log "  each run: 300 events/s for 5 min, the partition from 60 s to 240 s; preflight ${CHAOS_PREFLIGHT_S}s; context $CTX"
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
mkdir -p "$OUT/runs"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

# Ctrl-C: the runner deletes the iptables rules on SIGINT (and the debug container deletes them itself at its deadline)
RUNNER_PID=""
cleanup() { [ -n "$RUNNER_PID" ] && kill -INT "$RUNNER_PID" 2>/dev/null && wait "$RUNNER_PID" 2>/dev/null || true; }
trap cleanup EXIT
trap 'exit 130' INT TERM

{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)   k6: $(k6 version | head -1)   kubectl context: $CTX"
  echo "settings: REPEATS=$REPEATS CELLS=[$CELL_LIST] GAP=$GAP CHAOS_PREFLIGHT_S=$CHAOS_PREFLIGHT_S"
  echo "ingest-api memory limit: $(K -n ep-app get deploy ingest-api -o jsonpath='{.spec.template.spec.containers[0].resources.limits.memory}')"
  echo "replicas (ep-app): $(K -n ep-app get deploy -o jsonpath='{range .items[*]}{.metadata.name}={.status.readyReplicas} {end}')"
} > "$OUT/env.txt"

# ---- 5. One row per run: what the edge saw, how ingest and the consumers behaved, and the recovery after the heal --
# The partition starts at inject_at and heals 180 s later. "fault" = 60 s after the start until the heal (the [1m]
# rates then show only partitioned traffic). first_edge_503_s: first 15 s sample with edge 5xx above 1/s.
row_json() {
  local res=$1 k6=$2 cell=$3 rep=$4 testid=$5
  jq -c --slurpfile k "$k6" --arg cell "$cell" --arg rep "$rep" --arg testid "$testid" '
    def ms: if . == null then null else (sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601 * 1000) end;
    def mx: [.[] | numbers] | if length == 0 then null else max end;
    def mn: [.[] | numbers] | if length == 0 then null else min end;
    def med: [.[] | numbers] | sort | if length == 0 then null else .[length / 2 | floor] end;
    def r3: if . == null then null else (. * 1000 | round / 1000) end;
    (.inject_at | ms) as $inj
    | ($k[0] // {}) as $k6
    | (.series | to_entries) as $s
    | def pts($p; $c): [$s[] | select((.key | startswith($p + "{")) and (.key | contains($c))) | .value[]];
      def win($p; $c; $from; $to): [pts($p; $c)[] | select(.[0] >= $from and .[0] < $to) | .[1]];
    ((.samples[0].steady // {}) | keys | map(select(startswith("lag-")))[0]) as $lagname
    | ([pts("edge_by_class"; "\"5\"")[] | select(.[0] >= $inj and .[1] > 1)] | sort_by(.[0]) | first | .[0]) as $e503
    | {
        testid: $testid, cell: $cell, rep: ($rep | tonumber), run: .run,
        mttd_s: .mttd_s, detected_by: .detected_by, mttr_s: .mttr_s, impact: .impact,
        recovered_after_heal_s: (if .mttr_s == null then null else ([.mttr_s - 180, 0] | max) end),
        first_edge_503_s: (if $e503 == null then null else (($e503 - $inj) / 1000) end),
        edge_5xx_per_s_fault: (win("edge_by_class"; "\"5\""; $inj + 60000; $inj + 180000) | med | r3),
        edge_2xx_per_s_fault: (win("edge_by_class"; "\"2\""; $inj + 60000; $inj + 180000) | med | r3),
        ingest_ready_min: (win("replicas"; "\"ingest-api\""; $inj; $inj + 180000) | mn),
        ingest_mem_base_mb: (win("ingest_memory"; ""; $inj - 60000; $inj) | med | if . == null then null else (. / 1048576 | round) end),
        ingest_mem_peak_mb: (win("ingest_memory"; ""; $inj; $inj + 240000) | mx | if . == null then null else (. / 1048576 | round) end),
        http503_per_s_max: ([pts("http_503"; "")[] | .[1]] | mx | r3),
        send_errors_per_s_max: ([pts("kafka_send_errors"; "")[] | .[1]] | mx | r3),
        in_flight_max: ([pts("in_flight"; "ingest-api")[] | .[1]] | mx),
        checkpoint_errors_per_s_fault: (win("checkpoints"; "\"error\""; $inj + 60000; $inj + 180000) | med | r3),
        checkpoint_ok_per_s_fault: (win("checkpoints"; "\"ok\""; $inj + 60000; $inj + 180000) | med | r3),
        rule_batch_p99_fault_s: (win("consumer_batch_p99"; "rule-engine"; $inj + 60000; $inj + 180000) | med | r3),
        restarts: ([pts("restarts"; "")[] | .[1]] | mx // 0),
        lag_group: ($lagname // "" | ltrimstr("lag-")), max_lag: ([.samples[] | .steady[$lagname]] | mx),
        max_edge_err_ratio_1m: ([.samples[] | .steady["edge-errors-1m"]] | mx),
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

# ---- 6. Runs -------------------------------------------------------------------------------------------------------
for rep in $(seq 1 "$REPEATS"); do
  for cell in $(rotate $((rep - 1)) "${CELLS[@]}"); do
    id=$(exp_of "$cell")
    testid="i4-$cell-n$rep"; st=ok
    log "  $testid ($id)"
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
