#!/usr/bin/env bash
# I12 Who watches the watchers. Each run is one chaos-runner run (make chaos, chaos/runner): a short preflight, 100
# events/s through the edge, and from 2 min one fault of the alerting pipeline: Prometheus stopped 6 or 10 min,
# Alertmanager stopped 6 min, the pages routed to the blackhole for 6 min, or the control (a no-op misroute, pager to
# pager). While the runner goes, a watcher here reads the deadman checker's /metrics every 10 s (through the API server,
# not Prometheus) and posts a probe page to Alertmanager every 30 s (each in its own group); afterwards it reads which
# probe pages and deadman alarms reached webhook-sim. Every cell REPEATS times, the order rotated per repeat; after
# each run one summary.tsv row: whether and when the deadman alarmed, when the heartbeats stopped, probe pages posted,
# delivered, lost and their delay, Prometheus' series and memory, the audit.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh                                               the plan; touches nothing
#         CELLS="prom-down-10m" REPEATS=1 RESULTS_NAME=i12-trial ./run.sh  trial (~22 min)
#         ./run.sh                                                         the experiment (~4 h 30 min)
# Env:    CELLS      control prom-down-6m prom-down-10m am-down misroute (default all five)
#         REPEATS    runs per cell (3)
#         SETTLE_S   how long to wait before a run for the pipeline to be whole: Prometheus and Alertmanager ready,
#                    the normal Alertmanager config, the deadman hearing heartbeats and not alarmed (600)
#         GAP        seconds between runs (20)
#         CHAOS_PREFLIGHT_S  the runner's preflight (60 here)
#         EP_KUBE_CONTEXT    kube context (k3d-eventpulse)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="I12"
RESULTS_NAME="${RESULTS_NAME:-i12-$(date +%Y%m%d-%H%M)}"
REPEATS="${REPEATS:-3}"
CELL_LIST="${CELLS:-control prom-down-6m prom-down-10m am-down misroute}"
SETTLE_S="${SETTLE_S:-600}"
GAP="${GAP:-20}"
DRY_RUN="${DRY_RUN:-0}"
export CHAOS_PREFLIGHT_S="${CHAOS_PREFLIGHT_S:-60}"
export EP_KUBE_CONTEXT="${EP_KUBE_CONTEXT:-k3d-eventpulse}"
CTX="$EP_KUBE_CONTEXT"
# my estimate: 60 s preflight + 480 s load + the rollback's rollout + 60 s recovery window + audit drain
RUN_S=1050
FAULT_S=600
exp_of() {
  case "$1" in control) echo I12-control ;; prom-down-6m) echo I12-prometheus-down ;; prom-down-10m) echo I12-prometheus-down-10m ;;
    am-down) echo I12-alertmanager-down ;; misroute) echo I12-alert-misroute ;; esac
}
# how long the fault lasts (s); it starts at inject_at
fault_of() { case "$1" in prom-down-10m) echo 600 ;; *) echo 360 ;; esac; }
WATCH_S=10; PROBE_EVERY=3   # the watcher samples every 10 s and posts a probe page every 3rd sample (30 s)

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY="$OUT/summary.tsv"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[i12 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for c in $CELL_LIST; do [ -n "$(exp_of "$c")" ] || die "unknown cell '$c' (control prom-down-6m prom-down-10m am-down misroute)"; done

# ---- 3. Plan: every cell per repeat, the order rotated per repeat ------------------------------------------------
read -ra CELLS <<<"$CELL_LIST"
n_runs=$(( ${#CELLS[@]} * REPEATS ))
log "I12 plan: ${#CELLS[@]} cells x $REPEATS repeats = $n_runs runs, about $(( n_runs * (RUN_S + GAP) / 60 )) min; results $OUT"
log "  each run: 100 events/s for 12 min (16 min for prom-down-10m), the fault from 2 min; a watcher reads the deadman every ${WATCH_S}s and posts a probe page every $((WATCH_S * PROBE_EVERY))s; preflight ${CHAOS_PREFLIGHT_S}s"
for c in "${CELLS[@]}"; do [ -f "$REPO/chaos/experiments/$(exp_of "$c").yaml" ] || die "missing experiment file for $c"; done
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  rep $r: $(rotate $((r - 1)) "${CELLS[@]}")"; done
  for c in "${CELLS[@]}"; do log "  $c: $(exp_of "$c"), fault $(fault_of "$c") s"; done
  log "DRY_RUN=1: nothing was started or changed"
  exit 0
fi

# ---- 4. Checks ---------------------------------------------------------------------------------------------------
for c in node jq python3 kubectl k6 sha256sum; do command -v "$c" >/dev/null || die "'$c' not found"; done
K() { kubectl --context "$CTX" "$@"; }
K get ns ep-app ep-data >/dev/null 2>&1 || die "context $CTX does not reach a cluster with ep-app and ep-data (make k8s-up && make k8s-deploy)"
! K -n default get configmap chaos-lock >/dev/null 2>&1 || die "default/chaos-lock exists: another chaos run is active or crashed (make chaos-revert-all)"
mkdir -p "$OUT/runs"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

# Ctrl-C: the runner reverts on SIGINT (Prometheus / Alertmanager back to their replicas, the Alertmanager config before)
RUNNER_PID=""
WATCH_PID=""
cleanup() {
  [ -n "$WATCH_PID" ] && kill "$WATCH_PID" 2>/dev/null || true
  [ -n "$RUNNER_PID" ] && kill -INT "$RUNNER_PID" 2>/dev/null && wait "$RUNNER_PID" 2>/dev/null || true
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# ---- 5. The normal pipeline: what every run starts from -----------------------------------------------------------
# a Service through the API server's proxy (no port-forward, and not through Prometheus)
raw() { K get --raw "/api/v1/namespaces/$1/services/$2/proxy$3"; }
am_conf() { K -n ep-observability get secret alertmanager-kps-alertmanager -o json | jq -S .data | sha256sum | cut -c1-16; }
# "alarm age beats" from the deadman's /metrics, "- - -" when it cannot be read
deadman_now() {
  raw ep-app deadman:8121 /metrics 2>/dev/null | awk '
    /^ep_deadman_alarm /{a=$2} /^ep_deadman_last_heartbeat_age_seconds /{g=$2} /^ep_deadman_heartbeats_total /{b=$2}
    END { printf "%s %s %s\n", (a == "" ? "-" : a), (g == "" ? "-" : g), (b == "" ? "-" : b) }' || echo "- - -"
}
cr_ready() { K -n ep-observability get "$1" kps-"$2" -o json | jq -e '(.spec.replicas // 1) >= 1' >/dev/null && \
  K -n ep-observability get pods -l "app.kubernetes.io/name=$2" -o json | jq -e '[.items[] | select((.status.containerStatuses // []) | length > 0 and all(.ready))] | length >= 1' >/dev/null; }
NORMAL_AM=$(am_conf)
K -n ep-observability get secret alertmanager-kps-alertmanager -o json | jq -r '.data | to_entries[0].value | @base64d' | grep -q 'receiver: pager' \
  || die "no route uses receiver pager in the live Alertmanager config: a misroute is still active (make chaos-revert-all)"
read -r a0 g0 b0 <<<"$(deadman_now)"
[ "$a0" != - ] || die "cannot read the deadman's /metrics through the API server (ep-app/deadman:8121)"
raw ep-app webhook-sim:8090 /_health >/dev/null 2>&1 || die "cannot reach webhook-sim through the API server (ep-app/webhook-sim:8090)"
{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)   k6: $(k6 version | head -1)   kubectl context: $CTX   host cpus: $(nproc)"
  echo "settings: REPEATS=$REPEATS CELLS=[$CELL_LIST] SETTLE_S=$SETTLE_S GAP=$GAP CHAOS_PREFLIGHT_S=$CHAOS_PREFLIGHT_S WATCH_S=$WATCH_S"
  echo "alertmanager config hash (normal): $NORMAL_AM"
  echo "deadman now: alarm=$a0 age=$g0 beats=$b0   silence: $(K -n ep-app get deploy deadman -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="DEADMAN_SILENCE_MS")].value}') ms"
  echo "prometheus: $(K -n ep-observability get prometheus kps-prometheus -o jsonpath='{.spec.version} replicas={.spec.replicas} retention={.spec.retention}')"
  echo "alertmanager: $(K -n ep-observability get alertmanager kps-alertmanager -o jsonpath='{.spec.version} replicas={.spec.replicas}')"
} > "$OUT/env.txt"
# settled: Prometheus and Alertmanager ready, the normal Alertmanager config, the deadman hearing beats, no alarm
settled() {
  local a g b
  cr_ready prometheus prometheus && cr_ready alertmanager alertmanager || return 1
  [ "$(am_conf)" = "$NORMAL_AM" ] || return 1
  read -r a g b <<<"$(deadman_now)"
  [ "$a" = 0 ] && [ "$g" != - ] && awk -v g="$g" 'BEGIN { exit !(g < 90) }'
}
wait_settled() {
  local t=0
  until settled; do
    [ "$t" -ge "$SETTLE_S" ] && return 1
    sleep 10; t=$((t + 10))
  done
}
# the watcher: every WATCH_S s one line "epoch_ms alarm age beats probe_seq post_ok" to $1; every PROBE_EVERY-th sample
# it posts a probe page (its own group: alertname + slo) to Alertmanager, active for 2 min
watch_run() {
  local out=$1 testid=$2 i=0 seq=0 ok now body
  while :; do
    now=$(date +%s%3N); ok=-; seq_out=-
    if [ $((i % PROBE_EVERY)) -eq 0 ]; then
      seq=$((seq + 1)); seq_out=$seq
      body=$(jq -nc --arg r "$testid" --arg s "$seq" --arg st "$(date -u +%FT%TZ)" --arg en "$(date -u -d '+2 min' +%FT%TZ)" \
        '[{labels: {alertname: "I12ProbePage", severity: "page", slo: ("probe-" + $r + "-" + $s), run: $r, probe_seq: $s},
           annotations: {summary: "I12 probe page"}, startsAt: $st, endsAt: $en}]')
      if printf '%s' "$body" | K create --raw /api/v1/namespaces/ep-observability/services/kps-alertmanager:9093/proxy/api/v2/alerts -f - >/dev/null 2>&1; then ok=1; else ok=0; fi
    fi
    printf '%s %s %s %s\n' "$now" "$(deadman_now)" "$seq_out" "$ok" >>"$out"
    i=$((i + 1)); sleep "$WATCH_S"
  done
}

# ---- 6. One row per run --------------------------------------------------------------------------------------------
# Times count from inject_at (the fault, 2 min into the load). From the watcher: deadman_alarm_after_s = the first
# sample with ep_deadman_alarm 1; beats_stopped_after_s = when the last heartbeat before the longest silence came (the
# sample's time minus its heartbeat age); deadman_unread = samples where its /metrics could not be read. From
# webhook-sim: probes_delivered = probe pages (this run's) that reached /alerts/page firing, their delay after the
# post; probes_lost = posted (accepted) but never delivered; deadman_notices = deliveries to /alerts/deadman in the run.
row_json() {
  local res=$1 k6=$2 cell=$3 rep=$4 testid=$5 fault=$6 watch=$7 pages=$8 dead=$9
  jq -c --slurpfile k "$k6" --slurpfile w "$watch" --slurpfile pg "$pages" --slurpfile dm "$dead" \
     --arg cell "$cell" --arg rep "$rep" --arg testid "$testid" --argjson F "$fault" '
    def ms: if . == null then null else (sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601 * 1000) end;
    def mx: [.[] | numbers] | if length == 0 then null else max end;
    def med: [.[] | numbers] | sort | if length == 0 then null else .[length / 2 | floor] end;
    (.inject_at | ms) as $inj
    | ($k[0] // {}) as $k6
    | ($w[0] // []) as $w
    | (.series | to_entries) as $s
    | def pts($p): [$s[] | select(.key | startswith($p + "{")) | .value[]];
    ([$w[] | select(.t >= $inj and .alarm == 1) | .t] | first) as $alarm_t
    | ([$w[] | select(.t >= $inj and .age != null)] | max_by(.age) // null) as $gap
    | ([$w[] | select(.seq != null)]) as $posts
    | ([($pg[0].deliveries // [])[] | . as $d | ($d.body.alerts // [])[]
        | select(.labels.run == $testid and .labels.alertname == "I12ProbePage" and .status == "firing")
        | {seq: (.labels.probe_seq | tonumber), at: ($d.at | ms)}] | group_by(.seq) | map(min_by(.at))) as $deliv
    | ([$posts[] | select(.ok == 1) | .seq as $q | .t as $pt
        | ([$deliv[] | select(.seq == $q) | .at] | first) as $at
        | {seq: $q, t: $pt, in_fault: ($pt >= $inj and $pt < $inj + $F * 1000), delay: (if $at == null then null else (($at - $pt) / 1000) end)}]) as $pr
    | {
        testid: $testid, cell: $cell, rep: ($rep | tonumber), fault_s: $F, run: .run,
        deadman_alarm: ($alarm_t != null),
        deadman_alarm_after_s: (if $alarm_t == null then null else (($alarm_t - $inj) / 1000 | round) end),
        heartbeat_gap_max_s: (if $gap == null then null else ($gap.age | round) end),
        beats_stopped_after_s: (if $gap == null or $gap.age < 90 then null else ((($gap.t - $gap.age * 1000) - $inj) / 1000 | round) end),
        deadman_unread: ([$w[] | select(.t >= $inj and .alarm == null)] | length),
        deadman_notices: ([($dm[0].deliveries // [])[] | select((.at | ms) >= $inj)] | length),
        probes_posted: ($posts | length), probes_post_failed: ([$posts[] | select(.ok == 0)] | length),
        probes_delivered: ([$pr[] | select(.delay != null)] | length),
        probes_lost: ([$pr[] | select(.delay == null)] | length),
        fault_probes_ok: ([$pr[] | select(.in_fault)] | length),
        fault_probes_delivered: ([$pr[] | select(.in_fault and .delay != null)] | length),
        fault_post_failed: ([$posts[] | select(.ok == 0 and .t >= $inj and .t < $inj + $F * 1000)] | length),
        probe_delay_med_s: ([$pr[] | .delay] | med | if . == null then null else round end),
        probe_delay_max_s: ([$pr[] | .delay] | mx | if . == null then null else round end),
        prom_series_max: ([pts("prom_head_series")[] | .[1]] | mx),
        prom_memory_max_mb: ([pts("prom_memory")[] | .[1]] | mx | if . == null then null else (. / 1048576 | round) end),
        prom_gap_s: ([pts("up_targets")[] | .[0]] | sort | [range(1; length) as $i | (.[$i] - .[$i - 1])] | mx | if . == null then null else (. / 1000 | round) end),
        mttd_s: .mttd_s, detected_by: .detected_by, mttr_s: .mttr_s, impact: .impact,
        alerts_after_inject: ([.alerts[] | select(.startsAt >= $inj) | .name] | unique | join(",")),
        k6_requests: $k6.requests, k6_202: $k6.by_status["202"], k6_dropped: $k6.dropped_iterations,
        accepted: .audit.accepted, stored: .audit.stored, lost: .audit.lost, duplicates: .audit.duplicates, drained: .audit.drained,
        reverts_ok: .reverts_ok, human_action: (.human_action | length),
        reasons: (.verdict.reasons | join("; ")),
        verdict: .verdict.result
      }' "$res"
}
# the watcher's lines as JSON
watch_json() {
  jq -R -s 'split("\n") | map(select(length > 0) | split(" ")) | map({t: (.[0] | tonumber), alarm: (.[1] | tonumber? // null),
    age: (.[2] | tonumber? // null), beats: (.[3] | tonumber? // null), seq: (.[4] | tonumber? // null), ok: (.[5] | tonumber? // null)})' "$1"
}

# ---- 7. Runs -------------------------------------------------------------------------------------------------------
for rep in $(seq 1 "$REPEATS"); do
  for cell in $(rotate $((rep - 1)) "${CELLS[@]}"); do
    id=$(exp_of "$cell")
    testid="i12-$cell-n$rep"; st=ok
    log "  $testid ($id)"
    if ! wait_settled; then
      log "  REFUSED: the alerting pipeline is not whole after ${SETTLE_S} s (Prometheus, Alertmanager, its config, the deadman)"
      record "$testid" "chaos" "$(date +%s)" "$(date +%s)" "REFUSED_NOT_SETTLED"; continue
    fi
    t0=$(date +%s)
    : >"$OUT/runs/$testid.watch.tsv"
    watch_run "$OUT/runs/$testid.watch.tsv" "$testid" &
    WATCH_PID=$!
    # the runner prints "record: chaos/results/<id>/<run>.json" when it wrote a result; its own log goes to stderr
    ( cd "$REPO" && exec node chaos/runner/cli.ts run "$id" ) >"$OUT/runs/$testid.out" 2>"$OUT/runs/$testid.log" &
    RUNNER_PID=$!
    wait "$RUNNER_PID" || st="RUNNER_EXIT_$?"
    RUNNER_PID=""
    kill "$WATCH_PID" 2>/dev/null || true; wait "$WATCH_PID" 2>/dev/null || true; WATCH_PID=""
    t1=$(date +%s)
    watch_json "$OUT/runs/$testid.watch.tsv" >"$OUT/runs/$testid.watch.json"
    raw ep-app webhook-sim:8090 "/_received?path=/alerts/page" >"$OUT/runs/$testid.pages.json" 2>/dev/null || echo '{}' >"$OUT/runs/$testid.pages.json"
    raw ep-app webhook-sim:8090 "/_received?path=/alerts/deadman" >"$OUT/runs/$testid.deadman.json" 2>/dev/null || echo '{}' >"$OUT/runs/$testid.deadman.json"
    res=$(sed -n 's/^ *record: //p' "$OUT/runs/$testid.out" | tail -1)
    if [ -n "$res" ] && [ -s "$REPO/$res" ]; then
      cp "$REPO/$res" "$OUT/runs/$testid.json"
      run=$(jq -r .run "$OUT/runs/$testid.json")
      k6sum="$REPO/.run/chaos/$run/k6-load.json"
      [ -s "$k6sum" ] && cp "$k6sum" "$OUT/runs/$testid.k6.json" || echo '{}' >"$OUT/runs/$testid.k6.json"
      [ "$st" = ok ] && st=$(jq -r .verdict.result "$OUT/runs/$testid.json")
      row_json "$OUT/runs/$testid.json" "$OUT/runs/$testid.k6.json" "$cell" "$rep" "$testid" "$(fault_of "$cell")" "$OUT/runs/$testid.watch.json" "$OUT/runs/$testid.pages.json" "$OUT/runs/$testid.deadman.json" >"$OUT/runs/$testid.row.json" \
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
