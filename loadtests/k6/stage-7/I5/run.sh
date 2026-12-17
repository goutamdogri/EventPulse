#!/usr/bin/env bash
# I5 Disk fill. Each run is one chaos-runner run (make chaos, chaos/runner): a short preflight, 6 min of 300
# events/s through the edge, and from 60 s to 300 s a file of FIXED size (1 GiB) on the volume of ClickHouse, one
# Kafka broker or the Postgres core primary. Locally the volumes are local-path directories on the laptop's own disk,
# so the fill takes host disk space: this script refuses to start without enough free space, and a watchdog stops the
# run (the runner then deletes the file) if the host's free space nears kubelet's eviction threshold.
# Every target REPEATS times, the order rotated per repeat; after each run one summary.tsv row.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh                                               the plan; touches nothing
#         TARGETS="clickhouse" REPEATS=1 RESULTS_NAME=i5-trial ./run.sh    trial (~10 min)
#         ./run.sh                                                         the experiment (~1 h 35 min)
# Env:    TARGETS      clickhouse kafka postgres (default all three)
#         REPEATS      runs per target (3)
#         FILL_GB      the size written in the experiment files (1); only used for the free-space check here
#         EVICT_PCT    kubelet's hard eviction threshold nodefs.available (5 %, deploy/k3d/cluster.yaml)
#         MARGIN_GB    free space required above that threshold after the fill (2); the guard before a run needs
#                      size x EVICT_PCT + FILL_GB + MARGIN_GB free, so the fill can never push a node into DiskPressure
#         The watchdog stops the run when free space falls below size x EVICT_PCT + 1 GiB.
#         DOCKER_ROOT  the filesystem the k3d nodes (and so the local-path volumes) live on (docker's root dir)
#         GAP          seconds between runs (20)
#         CHAOS_PREFLIGHT_S  the runner's preflight (60 here)
#         EP_KUBE_CONTEXT    kube context (k3d-eventpulse)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="I5"
RESULTS_NAME="${RESULTS_NAME:-i5-$(date +%Y%m%d-%H%M)}"
REPEATS="${REPEATS:-3}"
TARGET_LIST="${TARGETS:-clickhouse kafka postgres}"
FILL_GB="${FILL_GB:-1}"
EVICT_PCT="${EVICT_PCT:-5}"
MARGIN_GB="${MARGIN_GB:-2}"
GAP="${GAP:-20}"
DRY_RUN="${DRY_RUN:-0}"
export CHAOS_PREFLIGHT_S="${CHAOS_PREFLIGHT_S:-60}"
export EP_KUBE_CONTEXT="${EP_KUBE_CONTEXT:-k3d-eventpulse}"
CTX="$EP_KUBE_CONTEXT"
# about 10 min a run: 60 s preflight + 360 s load + 60 s recovery window + audit drain + setup (my estimate)
RUN_S=600
declare -A EXP=( [clickhouse]=I5-disk-fill-clickhouse [kafka]=I5-disk-fill-kafka [postgres]=I5-disk-fill-postgres )

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY="$OUT/summary.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[i5 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for t in $TARGET_LIST; do [ -n "${EXP[$t]:-}" ] || die "unknown target '$t' (clickhouse, kafka, postgres)"; done

# ---- 3. Plan -----------------------------------------------------------------------------------------------------
read -ra TGTS <<<"$TARGET_LIST"
n_runs=$(( ${#TGTS[@]} * REPEATS ))
log "I5 plan: ${#TGTS[@]} targets x $REPEATS repeats = $n_runs runs, about $(( n_runs * (RUN_S + GAP) / 60 )) min; results $OUT"
log "  each run: 300 events/s for 6 min, ${FILL_GB} GiB written at 60 s and deleted at 300 s; needs size x ${EVICT_PCT} % + $((FILL_GB + MARGIN_GB)) GiB free on docker's disk"
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  rep $r: $(rotate $((r - 1)) "${TGTS[@]}")"; done
  log "DRY_RUN=1: nothing was started or written"
  exit 0
fi

# ---- 4. Checks ---------------------------------------------------------------------------------------------------
for c in node jq python3 kubectl k6 docker df; do command -v "$c" >/dev/null || die "'$c' not found"; done
K() { kubectl --context "$CTX" "$@"; }
K get ns ep-app ep-data >/dev/null 2>&1 || die "context $CTX does not reach a cluster with ep-app and ep-data (make k8s-up && make k8s-deploy)"
! K -n default get configmap chaos-lock >/dev/null 2>&1 || die "default/chaos-lock exists: another chaos run is active or crashed (make chaos-revert-all)"
DOCKER_ROOT="${DOCKER_ROOT:-$(docker info -f '{{.DockerRootDir}}' 2>/dev/null || echo /var/lib/docker)}"
# df -B1 --output=avail: free bytes of the filesystem holding DOCKER_ROOT (tail -1 drops the header line)
free_bytes() { df -B1 --output=avail "$DOCKER_ROOT" | tail -1 | tr -d ' '; }
GiB=$((1024 * 1024 * 1024))
SIZE_B=$(df -B1 --output=size "$DOCKER_ROOT" | tail -1 | tr -d ' ')
EVICT_B=$(( SIZE_B * EVICT_PCT / 100 ))       # below this much free, kubelet reports DiskPressure and evicts pods
NEED_B=$(( EVICT_B + (FILL_GB + MARGIN_GB) * GiB ))
FLOOR_B=$(( EVICT_B + GiB ))                  # the watchdog's floor
pressure() { K get nodes -o jsonpath='{range .items[*]}{.metadata.name}={.status.conditions[?(@.type=="DiskPressure")].status} {end}'; }
mkdir -p "$OUT/runs" "$OUT/specs"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

RUNNER_PID=""; WATCH_PID=""
cleanup() {
  [ -n "$WATCH_PID" ] && kill "$WATCH_PID" 2>/dev/null || true
  # SIGINT makes the runner revert: rm -f of the fill file (the debug container also deletes it at its deadline)
  [ -n "$RUNNER_PID" ] && kill -INT "$RUNNER_PID" 2>/dev/null && wait "$RUNNER_PID" 2>/dev/null || true
}
trap cleanup EXIT
trap 'exit 130' INT TERM

{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)   k6: $(k6 version | head -1)   kubectl context: $CTX"
  echo "host disk ($DOCKER_ROOT): $(df -h --output=size,used,avail,pcent "$DOCKER_ROOT" | tail -1)"
  echo "DiskPressure: $(pressure)"
  echo "storage classes of ep-data PVCs: $(K -n ep-data get pvc -o jsonpath='{range .items[*]}{.metadata.name}={.spec.storageClassName} {end}')"
  echo "settings: REPEATS=$REPEATS TARGETS=[$TARGET_LIST] FILL_GB=$FILL_GB EVICT_PCT=$EVICT_PCT MARGIN_GB=$MARGIN_GB GAP=$GAP need=$((NEED_B / GiB)) GiB floor=$((FLOOR_B / GiB)) GiB"
} > "$OUT/env.txt"

# ---- 5. Per run: the Postgres primary, the disk guard, the watchdog -----------------------------------------------
primary_pg() {
  local h
  h=$(K -n ep-data exec pg-directory-0 -c postgres -- sh -c "psql -U \"\$POSTGRES_USER\" -d directory -Atqc \"SELECT node FROM core_primary WHERE cluster = 'core'\"" 2>/dev/null)
  [[ "$h" =~ ^postgres(-replica)?$ ]] || die "could not read the Postgres core primary (got '$h')"
  echo "$h"
}
# the watchdog: every 5 s; below FLOOR_B it writes a flag and SIGINTs the runner, which deletes the fill file
watchdog() {
  local pid=$1 flag=$2
  while kill -0 "$pid" 2>/dev/null; do
    if [ "$(free_bytes)" -lt "$FLOOR_B" ]; then
      echo "$(date -Is) free $(free_bytes) B < floor $FLOOR_B B" >"$flag"
      kill -INT "$pid" 2>/dev/null; return
    fi
    sleep 5
  done
}

# ---- 6. One row per run --------------------------------------------------------------------------------------------
# fill window = 60 s after the fill starts until it is deleted (240 s later); node_fs_drop_mb = baseline median minus
# fill-window median of the node filesystem's free bytes (does the node see the 1 GiB?); pvc_metric = any
# kubelet_volume_stats series for ep-data at all (local-path volumes may have none).
row_json() {
  local res=$1 k6=$2 target=$3 rep=$4 testid=$5 watch=$6 free0=$7
  jq -c --slurpfile k "$k6" --arg target "$target" --arg rep "$rep" --arg testid "$testid" --arg watch "$watch" --arg free0 "$free0" '
    def ms: if . == null then null else (sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601 * 1000) end;
    def mx: [.[] | numbers] | if length == 0 then null else max end;
    def med: [.[] | numbers] | sort | if length == 0 then null else .[length / 2 | floor] end;
    (.inject_at | ms) as $inj
    | ($k[0] // {}) as $k6
    | (.series | to_entries) as $s
    | def pts($p; $c): [$s[] | select((.key | startswith($p + "{")) and (.key | contains($c))) | .value[]];
      def win($p; $c; $from; $to): [pts($p; $c)[] | select(.[0] >= $from and .[0] < $to) | .[1]];
    {
        testid: $testid, target: $target, rep: ($rep | tonumber), run: .run,
        victim: ([.timeline[] | select(.kind == "inject") | .detail] | first),
        host_free_gb_before: (($free0 | tonumber) / 1073741824 * 10 | round / 10),
        mttd_s: .mttd_s, detected_by: .detected_by, mttr_s: .mttr_s, impact: .impact,
        node_fs_drop_mb: ((win("node_fs_avail"; ""; $inj - 60000; $inj) | med) as $b | (win("node_fs_avail"; ""; $inj + 60000; $inj + 240000) | med) as $f
          | if $b == null or $f == null then null else (($b - $f) / 1048576 | round) end),
        pvc_metric: (pts("pvc_used"; "") | length > 0),
        disk_pressure_seen: ((pts("disk_pressure"; "") | map(.[1]) | mx // 0) > 0),
        evicted_max: (pts("evicted"; "") | map(.[1]) | mx // 0),
        restarts: (pts("restarts"; "") | map(.[1]) | mx // 0),
        p99_base_ms: (win("p99"; "ingest-api"; $inj - 60000; $inj) | med | if . == null then null else (. * 1000 | round) end),
        p99_fill_ms: (win("p99"; "ingest-api"; $inj + 60000; $inj + 240000) | med | if . == null then null else (. * 1000 | round) end),
        err_window_s: ([.samples[] | .steady["ingest-errors-1m"] | numbers | select(. > 0.001)] | length * 5),
        max_lag_sink: ([.samples[] | .steady["lag-sink-clickhouse"]] | mx),
        alerts_after_inject: ([.alerts[] | select(.startsAt >= $inj) | .name] | unique | join(",")),
        watchdog_tripped: ($watch == "1"),
        k6_requests: $k6.requests, k6_202: $k6.by_status["202"], k6_503: $k6.by_status["503"],
        k6_other_5xx: $k6.by_status.other_5xx, k6_neterr: $k6.by_status.network_error,
        k6_dropped: $k6.dropped_iterations, k6_p99_ms: ($k6.latency_ms["p(99)"] // null),
        accepted: .audit.accepted, stored: .audit.stored, lost: .audit.lost, duplicates: .audit.duplicates, drained: .audit.drained,
        budget_ingest: .budget["ingest-availability"], reverts_ok: .reverts_ok,
        human_action: (.human_action | length),
        reasons: (.verdict.reasons | join("; ")),
        verdict: .verdict.result
      }' "$res"
}

# ---- 7. Runs -------------------------------------------------------------------------------------------------------
for rep in $(seq 1 "$REPEATS"); do
  for tgt in $(rotate $((rep - 1)) "${TGTS[@]}"); do
    id="${EXP[$tgt]}"; testid="i5-$tgt-n$rep"; st=ok
    log "  $testid ($id)"
    # the guard: enough free host space, and no node already under DiskPressure (that run would be contaminated)
    free0=$(free_bytes)
    if [ "$free0" -lt "$NEED_B" ]; then
      log "  REFUSED: $((free0 / GiB)) GiB free on $DOCKER_ROOT, need $((NEED_B / GiB)) GiB (${EVICT_PCT} % eviction threshold + ${FILL_GB} GiB fill + ${MARGIN_GB} GiB margin)"
      record "$testid" "chaos" "$(date +%s)" "$(date +%s)" "REFUSED_DISK"; continue
    fi
    if pressure | grep -q '=True'; then
      log "  REFUSED: a node reports DiskPressure ($(pressure))"
      record "$testid" "chaos" "$(date +%s)" "$(date +%s)" "REFUSED_PRESSURE"; continue
    fi
    spec="$OUT/specs/$id.yaml"
    cp "$REPO/chaos/experiments/$id.yaml" "$spec"
    if [ "$tgt" = postgres ]; then
      p=$(primary_pg); sed -i "s#app.kubernetes.io/name=postgres\b#app.kubernetes.io/name=$p#g" "$spec"; log "  postgres core primary is $p"
    fi
    flag="$OUT/runs/$testid.watchdog"; rm -f "$flag"
    t0=$(date +%s)
    ( cd "$REPO" && exec node chaos/runner/cli.ts run "$id" --file "$spec" ) >"$OUT/runs/$testid.out" 2>"$OUT/runs/$testid.log" &
    RUNNER_PID=$!
    watchdog "$RUNNER_PID" "$flag" & WATCH_PID=$!
    wait "$RUNNER_PID" || st="RUNNER_EXIT_$?"
    kill "$WATCH_PID" 2>/dev/null || true; RUNNER_PID=""; WATCH_PID=""
    t1=$(date +%s)
    watch=0; [ -s "$flag" ] && { watch=1; st="WATCHDOG"; log "  WATCHDOG stopped the run: $(cat "$flag")"; }
    res=$(sed -n 's/^ *record: //p' "$OUT/runs/$testid.out" | tail -1)
    if [ -n "$res" ] && [ -s "$REPO/$res" ]; then
      cp "$REPO/$res" "$OUT/runs/$testid.json"
      run=$(jq -r .run "$OUT/runs/$testid.json")
      k6sum="$REPO/.run/chaos/$run/k6-load.json"
      [ -s "$k6sum" ] && cp "$k6sum" "$OUT/runs/$testid.k6.json" || echo '{}' >"$OUT/runs/$testid.k6.json"
      [ "$st" = ok ] && st=$(jq -r .verdict.result "$OUT/runs/$testid.json")
      row_json "$OUT/runs/$testid.json" "$OUT/runs/$testid.k6.json" "$tgt" "$rep" "$testid" "$watch" "$free0" >"$OUT/runs/$testid.row.json" \
        && python3 "$ANALYZE" jsonrow --json "$OUT/runs/$testid.row.json" --out "$SUMMARY" \
        || log "  WARN: could not build the row for $testid"
    else
      log "  WARN: no result for $testid (the runner refused or crashed: see $OUT/runs/$testid.log)"
    fi
    record "$testid" "chaos" "$t0" "$t1" "$st"
    log "  $testid: $st (host free now $(( $(free_bytes) / GiB )) GiB)"
    sleep "$GAP"
  done
done

[ -s "$SUMMARY" ] && python3 "$ANALYZE" table --all "$SUMMARY"
log "done. Zoom Grafana to the windows in $RUNS_TSV."
