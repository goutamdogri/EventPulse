#!/usr/bin/env bash
# S13 Fan-out tail latency. driver.mjs runs the real ShardRouter.scatter over N shards (a stub directory with exactly N,
# each through its Toxiproxy proxy) in a closed loop; this script runs every scenario x shard count REPEATS times
# (order rotated) and writes summary.tsv.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh
#         SCENARIOS="tail slow" SHARD_COUNTS="1 4" REPEATS=1 RESULTS_NAME=s13-trial ./run.sh     trial (~2 min)
#         ./run.sh                                                                          the experiment (~30 min)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="S13"
RESULTS_NAME="${RESULTS_NAME:-s13-$(date +%Y%m%d-%H%M)}"
REPEATS="${REPEATS:-3}"
SCENARIOS="${SCENARIOS:-baseline tail slow timeout-partial timeout-strict}"
SHARD_COUNTS="${SHARD_COUNTS:-1 2 3 4}"
export CONCURRENCY="${CONCURRENCY:-8}" DURATION_S="${DURATION_S:-20}" WARM_S="${WARM_S:-3}"
export TAIL_P="${TAIL_P:-0.005}" TAIL_MS="${TAIL_MS:-50}" SLOW_MS="${SLOW_MS:-100}"
export TIMEOUT_LAT_MS="${TIMEOUT_LAT_MS:-150}" TIMEOUT_JITTER_MS="${TIMEOUT_JITTER_MS:-100}" TIMEOUT_MS="${TIMEOUT_MS:-200}"
export TOXI_URL="${TOXI_URL:-http://localhost:8474}" SHARD_ORDER="${SHARD_ORDER:-s2:15442 s3:15443 s4:15444 s1:15434}"
DRIVER_CPUS="${DRIVER_CPUS:-3,9,4,10}"
GAP="${GAP:-4}"
DRY_RUN="${DRY_RUN:-0}"

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY="$OUT/summary.tsv"
TEXTFILE="$REPO/infra/compose/textfile/ep_s13.prom"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[s13 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for s in $SCENARIOS; do [[ "$s" =~ ^(baseline|tail|slow|timeout-partial|timeout-strict)$ ]] || die "unknown scenario '$s'"; done
for k in $SHARD_COUNTS; do [[ "$k" =~ ^[1-4]$ ]] || die "shard counts are 1..4, got '$k'"; done

# ---- 3. Plan: every (scenario, shard count) per repeat, the order rotated per repeat ----------------------------
CELLS=(); for s in $SCENARIOS; do for k in $SHARD_COUNTS; do CELLS+=("$s:$k"); done; done
n_runs=$(( ${#CELLS[@]} * REPEATS ))
log "S13 plan: ${#CELLS[@]} cells x $REPEATS repeats = $n_runs runs, about $(( n_runs * (WARM_S + DURATION_S + 3 + GAP) / 60 )) min; results $OUT"
log "  shards in order [$SHARD_ORDER] (the first is the slow one); $CONCURRENCY scatters at a time, ${DURATION_S}s measured after ${WARM_S}s"
log "  tail p=$TAIL_P +${TAIL_MS}ms; slow +${SLOW_MS}ms; timeout ${TIMEOUT_MS}ms vs ${TIMEOUT_LAT_MS}+-${TIMEOUT_JITTER_MS}ms"
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  rep $r: $(rotate $((r - 1)) "${CELLS[@]}")"; done
  log "DRY_RUN=1: nothing was started or measured"
  exit 0
fi

# ---- 4. Checks ---------------------------------------------------------------------------------------------------
for c in node jq python3 curl taskset pnpm; do command -v "$c" >/dev/null || die "'$c' not found"; done
set -a; . "$REPO/infra/compose/.env"; set +a
curl -fsS --max-time 3 "$TOXI_URL/version" >/dev/null || die "Toxiproxy not reachable at $TOXI_URL (make test-infra-up && make toxiproxy)"
for p in pg pg-shard-2 pg-shard-3 pg-shard-4; do
  curl -fsS --max-time 3 "$TOXI_URL/proxies/$p" | jq -e '.enabled == true' >/dev/null || die "Toxiproxy proxy '$p' missing or disabled (make toxiproxy)"
  [ "$(curl -fsS "$TOXI_URL/proxies/$p/toxics" | jq 'length')" = 0 ] || die "proxy '$p' has toxics left from something else: remove them first"
done
log "building @eventpulse/shard-router (git-ignored dist)"
( cd "$REPO" && pnpm --filter @eventpulse/shard-router build ) >/dev/null 2>&1 || die "shard-router build failed"
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }
mkdir -p "$OUT/runs"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
DRIVER_PID=""
cleanup() {
  [ -n "$DRIVER_PID" ] && kill "$DRIVER_PID" 2>/dev/null || true
  curl -fsS -X DELETE "$TOXI_URL/proxies/pg-shard-2/toxics/s13_latency" >/dev/null 2>&1 || true
  rm -f "$TEXTFILE" "$TEXTFILE.tmp"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)   toxiproxy: $(curl -fsS "$TOXI_URL/version")"
  echo "settings: REPEATS=$REPEATS SCENARIOS=[$SCENARIOS] SHARD_COUNTS=[$SHARD_COUNTS] SHARD_ORDER=[$SHARD_ORDER]"
  echo "          CONCURRENCY=$CONCURRENCY DURATION_S=$DURATION_S WARM_S=$WARM_S TAIL_P=$TAIL_P TAIL_MS=$TAIL_MS SLOW_MS=$SLOW_MS"
  echo "          TIMEOUT_LAT_MS=$TIMEOUT_LAT_MS TIMEOUT_JITTER_MS=$TIMEOUT_JITTER_MS TIMEOUT_MS=$TIMEOUT_MS driver cpus $DRIVER_CPUS"
} > "$OUT/env.txt"

# ---- 5. Runs -------------------------------------------------------------------------------------------------------
for rep in $(seq 1 "$REPEATS"); do
  for cell in $(rotate $((rep - 1)) "${CELLS[@]}"); do
    s="${cell%%:*}"; k="${cell##*:}"
    testid="s13-$s-k$k-n$rep"; st=ok
    log "  $testid"
    t0=$(date +%s)
    TEXTFILE="$TEXTFILE" taskset -c "$DRIVER_CPUS" node "$HERE/driver.mjs" --scenario "$s" --shards "$k" --rep "$rep" --out "$OUT/runs/$testid.json" \
      2>"$OUT/runs/$testid.log" >/dev/null &
    DRIVER_PID=$!
    wait "$DRIVER_PID" || st=DRIVER_FAILED
    DRIVER_PID=""
    t1=$(date +%s)
    [ -s "$OUT/runs/$testid.json" ] && st=$(jq -r .verdict "$OUT/runs/$testid.json")
    record "$testid" "scatter" "$t0" "$t1" "$st"
    if [ -s "$OUT/runs/$testid.json" ]; then
      python3 "$ANALYZE" jsonrow --json "$OUT/runs/$testid.json" --out "$SUMMARY" || log "  WARN: analyze.py failed for $testid"
    else
      log "  WARN: no result for $testid (see $OUT/runs/$testid.log)"
    fi
    sleep "$GAP"
  done
done

[ -s "$SUMMARY" ] && python3 "$ANALYZE" table --all "$SUMMARY"
log "done. Zoom Grafana to the windows in $RUNS_TSV."
