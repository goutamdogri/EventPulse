#!/usr/bin/env bash
# I2 Kill and drain nodes. Each run is one chaos-runner run (make chaos, chaos/runner): preflight (steady state for
# 120 s), 12 min of 300 events/s through the edge, and 2 min in ONE agent node is either drained (cordon + evict,
# PDBs respected) or hard-stopped (k3d: docker stop of the node container) for 6 min, then uncordoned / started
# again; then the recovery wait and the audit (every 202 of the run's tenant in ClickHouse). Drain and stop alternate,
# REPEATS times each. Before every run it saves which pods sit on the node; after it, one summary.tsv row.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh                                              the plan; touches nothing
#         VARIANTS="drain" REPEATS=1 RESULTS_NAME=i2-trial ./run.sh       trial (~17 min)
#         ./run.sh                                                        the experiment (~1 h 50 min)
# Env:    VARIANTS   drain and/or stop (default "drain stop")
#         REPEATS    runs per variant (3)
#         NODE       the node to hit (default auto: the first agent node, by name, that runs a Kafka broker)
#         GAP        seconds between runs (60): the node is back, but Kafka re-syncs; the next preflight checks too
#         EP_KUBE_CONTEXT  kube context (k3d-eventpulse); the runner refuses contexts not in CHAOS_CONTEXTS
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="I2"
RESULTS_NAME="${RESULTS_NAME:-i2-$(date +%Y%m%d-%H%M)}"
REPEATS="${REPEATS:-3}"
VARIANTS="${VARIANTS:-drain stop}"
NODE="${NODE:-auto}"
GAP="${GAP:-60}"
DRY_RUN="${DRY_RUN:-0}"
export EP_KUBE_CONTEXT="${EP_KUBE_CONTEXT:-k3d-eventpulse}"
CTX="$EP_KUBE_CONTEXT"
# about 17 min a run: 120 s preflight + 720 s load + recovery + audit drain (up to 300 s) + setup (my estimate)
RUN_S=1020
declare -A EXP=( [drain]=I2-node-drain [stop]=I2-node-stop )

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY="$OUT/summary.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[i2 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for v in $VARIANTS; do [ -n "${EXP[$v]:-}" ] || die "unknown variant '$v' (drain or stop)"; done

# ---- 3. Plan -----------------------------------------------------------------------------------------------------
read -ra VARS <<<"$VARIANTS"
n_runs=$(( ${#VARS[@]} * REPEATS ))
log "I2 plan: ${#VARS[@]} variants x $REPEATS repeats = $n_runs runs, about $(( n_runs * (RUN_S + GAP) / 60 )) min; results $OUT"
log "  each run: 300 events/s for 12 min; at 2 min one agent node ($NODE) drained or stopped for 6 min; context $CTX"
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  rep $r: $(rotate $((r - 1)) "${VARS[@]}")"; done
  log "DRY_RUN=1: nothing was started, drained or stopped"
  exit 0
fi

# ---- 4. Checks ---------------------------------------------------------------------------------------------------
for c in node jq python3 kubectl k6 docker; do command -v "$c" >/dev/null || die "'$c' not found"; done
K() { kubectl --context "$CTX" "$@"; }
K get ns ep-app ep-data >/dev/null 2>&1 || die "context $CTX does not reach a cluster with ep-app and ep-data (make k8s-up && make k8s-deploy)"
! K -n default get configmap chaos-lock >/dev/null 2>&1 || die "default/chaos-lock exists: another chaos run is active or crashed (make chaos-revert-all)"
# agent nodes only: the injectors refuse the server (control plane); k3d names them k3d-<cluster>-agent-<n>
agents=$(K get nodes -o name | sed 's#node/##' | grep -Ev 'server|control-plane|master' | sort)
[ -n "$agents" ] || die "no agent node: a node experiment needs one (deploy/k3d/cluster.yaml has 2)"
if [ "$NODE" = auto ]; then
  broker_nodes=$(K -n ep-data get pods -l strimzi.io/pool-name=combined -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' | sort -u)
  NODE=$(comm -12 <(echo "$agents") <(echo "$broker_nodes") | head -1)
  [ -n "$NODE" ] || die "no agent node runs a Kafka broker (brokers on: $broker_nodes)"
fi
echo "$agents" | grep -qx "$NODE" || die "NODE=$NODE is not an agent node (agents: $(echo $agents))"
# node-stop on k3d is "docker stop <node name>": the container must exist and be reachable without sudo
[[ " $VARIANTS " != *" stop "* ]] || docker inspect "$NODE" >/dev/null 2>&1 || die "docker cannot see the container $NODE (needed for the stop variant)"
mkdir -p "$OUT/runs" "$OUT/specs" "$OUT/placement"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

# Ctrl-C: the runner reverts its faults on SIGINT (uncordon / docker start); we only stop it and let it finish that
RUNNER_PID=""
cleanup() { [ -n "$RUNNER_PID" ] && kill -INT "$RUNNER_PID" 2>/dev/null && wait "$RUNNER_PID" 2>/dev/null || true; }
trap cleanup EXIT
trap 'exit 130' INT TERM

{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)   k6: $(k6 version | head -1)   kubectl context: $CTX"
  echo "nodes: $(K get nodes -L topology.kubernetes.io/zone --no-headers | awk '{print $1"("$NF")"}' | tr '\n' ' ')"
  echo "target node: $NODE"
  echo "settings: REPEATS=$REPEATS VARIANTS=[$VARIANTS] GAP=$GAP"
} > "$OUT/env.txt"

# ---- 5. Before each run: what sits on the node (outside the measured window), and the node must be healthy -----
placement() {
  # -A prints NAMESPACE first; only ep-app / ep-data are the platform (kube-system and observability left out)
  K get pods -A -o wide --field-selector "spec.nodeName=$NODE" --no-headers 2>/dev/null | awk '$1 ~ /^ep-(app|data)$/' >"$1" || true
}
node_ready() { [ "$(K get node "$NODE" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')" = True ] \
  && [ "$(K get node "$NODE" -o jsonpath='{.spec.unschedulable}')" != true ]; }
wait_node() {
  local until=$(( $(date +%s) + 300 ))
  until node_ready; do
    [ "$(date +%s)" -lt "$until" ] || { log "  WARN: $NODE not Ready/schedulable after 5 min (make chaos-revert-all; docker start $NODE)"; return 1; }
    sleep 5
  done
}

# ---- 6. One row per run: the runner's result + k6's summary + the placement, flattened -----------------------------
# node_notready_s: kill/drain -> first 15 s sample with the node not Ready (stop only); pending_clear_s: inject ->
# last sample with Pending pods in ep-app/ep-data; err_window_s: 5 s samples above the 0.1 % error ratio.
row_json() {
  local res=$1 k6=$2 variant=$3 rep=$4 testid=$5 pods=$6 datapods=$7
  jq -c --slurpfile k "$k6" --arg variant "$variant" --arg rep "$rep" --arg testid "$testid" --arg node "$NODE" \
     --argjson pods "$pods" --argjson datapods "$datapods" '
    def ms: if . == null then null else (sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601 * 1000) end;
    def mx: [.[] | numbers] | if length == 0 then null else max end;
    def mn: [.[] | numbers] | if length == 0 then null else min end;
    def ser($p): [.series | to_entries[] | select(.key | startswith($p + "{"))];
    def bytime: [.[] | .value[]] | group_by(.[0]) | map([.[0][0], (map(.[1] | numbers) | add)]);
    (.inject_at | ms) as $inj
    | ($k[0] // {}) as $k6
    | ([ser("node_ready")[] | select(.key | contains("\"" + $node + "\"")) | .value[]] | sort_by(.[0])) as $nr
    | ([$nr[] | select(.[0] >= $inj and .[1] < 1)] | first | .[0]) as $down
    | (ser("pending_pods") | bytime) as $pend
    | {
        testid: $testid, variant: $variant, rep: ($rep | tonumber), node: $node, run: .run,
        pods_on_node: $pods, data_pods_on_node: $datapods,
        mttd_s: .mttd_s, detected_by: .detected_by, mttr_s: .mttr_s, impact: .impact,
        node_notready_s: (if $down == null then null else (($down - $inj) / 1000) end),
        node_back_s: (if $down == null then null else ([$nr[] | select(.[0] > $down and .[1] >= 1)] | first | if . == null then null else ((.[0] - $inj) / 1000) end) end),
        max_pending: ([$pend[] | select(.[0] >= $inj) | .[1]] | mx),
        pending_clear_s: ([$pend[] | select(.[0] >= $inj and .[1] > 0) | .[0]] | if length == 0 then 0 else ((last - $inj) / 1000) end),
        max_under_replicated: ([ser("under_replicated")[] | .value[][1]] | mx),
        min_brokers: ([ser("kafka_brokers")[] | .value[][1]] | mn),
        err_window_s: ([.samples[] | .steady["ingest-errors-1m"] | numbers | select(. > 0.001)] | length * 5),
        max_err_ratio_1m: ([.samples[] | .steady["ingest-errors-1m"]] | mx),
        max_lag_sink: ([.samples[] | .steady["lag-sink-clickhouse"]] | mx),
        max_lag_processor: ([.samples[] | .steady["lag-processor"]] | mx),
        max_p99_ingest_ms: ([ser("p99")[] | select(.key | contains("ingest-api")) | .value[][1]] | mx | if . == null then null else (. * 1000 | round) end),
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
  for v in $(rotate $((rep - 1)) "${VARS[@]}"); do
    id="${EXP[$v]}"; testid="i2-$v-n$rep"; st=ok
    log "  $testid ($id on $NODE)"
    wait_node || { record "$testid" "chaos" "$(date +%s)" "$(date +%s)" "NODE_NOT_READY"; continue; }
    # the copy aims the fault at $NODE instead of "the node of the first broker pod" (which may be the server)
    spec="$OUT/specs/$testid.yaml"
    sed "s#of: { ns: ep-data, selector: strimzi.io/pool-name=combined }#node: $NODE#" "$REPO/chaos/experiments/$id.yaml" >"$OUT/specs/$id.yaml"
    grep -q "node: $NODE" "$OUT/specs/$id.yaml" || die "could not aim $id at $NODE (the inject line changed?)"
    cp "$OUT/specs/$id.yaml" "$spec"
    placement "$OUT/placement/$testid.txt"
    pods=$(wc -l <"$OUT/placement/$testid.txt"); datapods=$(awk '$1 == "ep-data"' "$OUT/placement/$testid.txt" | wc -l)
    log "  $NODE runs $pods ep-* pods ($datapods in ep-data): $(awk '$1 == "ep-data" {print $2}' "$OUT/placement/$testid.txt" | tr '\n' ' ')"
    t0=$(date +%s)
    ( cd "$REPO" && exec node chaos/runner/cli.ts run "$id" --file "$OUT/specs/$id.yaml" ) >"$OUT/runs/$testid.out" 2>"$OUT/runs/$testid.log" &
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
      row_json "$OUT/runs/$testid.json" "$OUT/runs/$testid.k6.json" "$v" "$rep" "$testid" "$pods" "$datapods" >"$OUT/runs/$testid.row.json" \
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
log "done. Zoom Grafana to the windows in $RUNS_TSV; placement per run in $OUT/placement/."
