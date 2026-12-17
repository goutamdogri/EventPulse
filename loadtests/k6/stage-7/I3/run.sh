#!/usr/bin/env bash
# I3 Network latency and loss. Each run is one chaos-runner run (make chaos, chaos/runner): a short preflight, 5 min
# of 300 events/s through the edge, and from 60 s to 240 s a tc netem fault inside the source pods, only towards one
# dependency: ingest-api -> Kafka, ingest-api -> Redis main, rule-engine -> PgBouncer (Postgres). Faults: 50 ms and
# 200 ms delay, 1 % loss. Every (link, fault) cell REPEATS times, the order rotated per repeat; after each run one
# summary.tsv row with baseline vs fault-window medians (ingest p99, Kafka send p99, Redis fail-open, batch p99).
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh                                                          the plan; touches nothing
#         LINKS="kafka" FAULTS="delay200" REPEATS=1 RESULTS_NAME=i3-trial ./run.sh    trial (~9 min)
#         ./run.sh                                                                    the experiment (~4 h)
# Env:    LINKS      kafka redis postgres (default all three)
#         FAULTS     delay50 delay200 loss1 (default all three)
#         REPEATS    runs per cell (3)
#         GAP        seconds between runs (20)
#         CHAOS_PREFLIGHT_S  the runner's preflight (60 here instead of its 120: a netem fault leaves nothing behind
#                    once its qdisc is deleted, so the system is steady again quickly)
#         EP_KUBE_CONTEXT    kube context (k3d-eventpulse)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="I3"
RESULTS_NAME="${RESULTS_NAME:-i3-$(date +%Y%m%d-%H%M)}"
REPEATS="${REPEATS:-3}"
LINKS="${LINKS:-kafka redis postgres}"
FAULTS="${FAULTS:-delay50 delay200 loss1}"
GAP="${GAP:-20}"
DRY_RUN="${DRY_RUN:-0}"
export CHAOS_PREFLIGHT_S="${CHAOS_PREFLIGHT_S:-60}"
export EP_KUBE_CONTEXT="${EP_KUBE_CONTEXT:-k3d-eventpulse}"
CTX="$EP_KUBE_CONTEXT"
# about 9 min a run: 60 s preflight + 300 s load + 60 s recovery window + audit drain + setup (my estimate)
RUN_S=540
# the experiment file of a cell (chaos/experiments): I3-net-delay-<link> is 200 ms (the catalog's original id)
exp_of() {
  case "$2" in delay200) echo "I3-net-delay-$1" ;; delay50) echo "I3-net-delay50-$1" ;; loss1) echo "I3-net-loss-$1" ;; esac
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
log() { printf '[i3 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for l in $LINKS; do [[ "$l" =~ ^(kafka|redis|postgres)$ ]] || die "unknown link '$l'"; done
for f in $FAULTS; do [[ "$f" =~ ^(delay50|delay200|loss1)$ ]] || die "unknown fault '$f'"; done

# ---- 3. Plan: every (link, fault) per repeat, the order rotated per repeat ----------------------------------------
CELLS=(); for l in $LINKS; do for f in $FAULTS; do CELLS+=("$l:$f"); done; done
n_runs=$(( ${#CELLS[@]} * REPEATS ))
log "I3 plan: ${#CELLS[@]} cells x $REPEATS repeats = $n_runs runs, about $(( n_runs * (RUN_S + GAP) / 60 )) min; results $OUT"
log "  each run: 300 events/s for 5 min, the fault from 60 s to 240 s; preflight ${CHAOS_PREFLIGHT_S}s; context $CTX"
for c in "${CELLS[@]}"; do [ -f "$REPO/chaos/experiments/$(exp_of "${c%%:*}" "${c##*:}").yaml" ] || die "missing experiment file for $c"; done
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

# Ctrl-C: the runner deletes the netem qdiscs on SIGINT (and the debug container deletes them itself at its deadline)
RUNNER_PID=""
cleanup() { [ -n "$RUNNER_PID" ] && kill -INT "$RUNNER_PID" 2>/dev/null && wait "$RUNNER_PID" 2>/dev/null || true; }
trap cleanup EXIT
trap 'exit 130' INT TERM

{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)   k6: $(k6 version | head -1)   kubectl context: $CTX"
  echo "settings: REPEATS=$REPEATS LINKS=[$LINKS] FAULTS=[$FAULTS] GAP=$GAP CHAOS_PREFLIGHT_S=$CHAOS_PREFLIGHT_S"
  echo "replicas (ep-app): $(K -n ep-app get deploy -o jsonpath='{range .items[*]}{.metadata.name}={.status.readyReplicas} {end}')"
} > "$OUT/env.txt"

# ---- 5. One row per run: baseline (before the fault) vs fault window, from the runner's recorded series ----------
# "fault" = 60 s after the injection until the fault ends (180 s): the [1m] rates need a minute to show only faulty
# traffic. Medians of the 15 s samples, so one odd scrape does not decide a cell.
row_json() {
  local res=$1 k6=$2 link=$3 fault=$4 rep=$5 testid=$6
  jq -c --slurpfile k "$k6" --arg link "$link" --arg fault "$fault" --arg rep "$rep" --arg testid "$testid" '
    def ms: if . == null then null else (sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601 * 1000) end;
    def mx: [.[] | numbers] | if length == 0 then null else max end;
    def med: [.[] | numbers] | sort | if length == 0 then null else .[length / 2 | floor] end;
    def r3: if . == null then null else (. * 1000 | round / 1000) end;
    def toms: if . == null then null else (. * 1000 | round) end;
    (.inject_at | ms) as $inj
    | ($k[0] // {}) as $k6
    | (.series | to_entries) as $s
    # values of the series whose key starts with $p and contains $c, at sample times in [from, to)
    | def win($p; $c; $from; $to): [$s[] | select((.key | startswith($p + "{")) and (.key | contains($c))) | .value[] | select(.[0] >= $from and .[0] < $to) | .[1]];
      def base($p; $c): win($p; $c; $inj - 60000; $inj) | med;
      def flt($p; $c): win($p; $c; $inj + 60000; $inj + 180000) | med;
    ((.samples[0].steady // {}) | keys | map(select(startswith("lag-")))[0]) as $lagname
    | {
        testid: $testid, link: $link, fault: $fault, rep: ($rep | tonumber), run: .run,
        mttd_s: .mttd_s, detected_by: .detected_by, mttr_s: .mttr_s, impact: .impact,
        p99_base_ms: (base("p99"; "ingest-api") | toms), p99_fault_ms: (flt("p99"; "ingest-api") | toms),
        kafka_send_p99_base_ms: (base("kafka_send_p99"; "") | toms), kafka_send_p99_fault_ms: (flt("kafka_send_p99"; "") | toms),
        batch_p99_base_ms: (base("consumer_batch_p99"; "rule-engine") | toms), batch_p99_fault_ms: (flt("consumer_batch_p99"; "rule-engine") | toms),
        fail_open_per_s_fault: (flt("idem_results"; "fail_open") | r3),
        idem_errors_per_s_fault: ([$s[] | select(.key | startswith("idem_redis_errors{")) | .value[] | select(.[0] >= $inj + 60000 and .[0] < $inj + 180000) | .[1]] | med | r3),
        http503_per_s_max: ([$s[] | select(.key | startswith("http_503{")) | .value[][1]] | mx | r3),
        rejected_per_s_max: ([$s[] | select(.key | startswith("batcher_rejected{")) | .value[][1]] | mx | r3),
        in_flight_max: ([$s[] | select((.key | startswith("in_flight{")) and (.key | contains("ingest-api"))) | .value[][1]] | mx),
        err_window_s: ([.samples[] | .steady["ingest-errors-1m"] | numbers | select(. > 0.001)] | length * 5),
        max_err_ratio_1m: ([.samples[] | .steady["ingest-errors-1m"]] | mx),
        lag_group: ($lagname // "" | ltrimstr("lag-")), max_lag: ([.samples[] | .steady[$lagname]] | mx),
        alerts_after_inject: ([.alerts[] | select(.startsAt >= $inj) | .name] | unique | join(",")),
        k6_requests: $k6.requests, k6_202: $k6.by_status["202"], k6_503: $k6.by_status["503"],
        k6_other_5xx: $k6.by_status.other_5xx, k6_neterr: $k6.by_status.network_error, k6_429: $k6.by_status["429"],
        k6_dropped: $k6.dropped_iterations, k6_p99_ms: ($k6.latency_ms["p(99)"] // null), k6_max_ms: ($k6.latency_ms.max // null),
        accepted: .audit.accepted, stored: .audit.stored, lost: .audit.lost, duplicates: .audit.duplicates, drained: .audit.drained,
        budget_availability: .budget["ingest-availability"], budget_latency: .budget["ingest-latency"], reverts_ok: .reverts_ok,
        human_action: (.human_action | length),
        reasons: (.verdict.reasons | join("; ")),
        verdict: .verdict.result
      }' "$res"
}

# ---- 6. Runs -------------------------------------------------------------------------------------------------------
for rep in $(seq 1 "$REPEATS"); do
  for cell in $(rotate $((rep - 1)) "${CELLS[@]}"); do
    l="${cell%%:*}"; f="${cell##*:}"; id=$(exp_of "$l" "$f")
    testid="i3-$l-$f-n$rep"; st=ok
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
      row_json "$OUT/runs/$testid.json" "$OUT/runs/$testid.k6.json" "$l" "$f" "$rep" "$testid" >"$OUT/runs/$testid.row.json" \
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
