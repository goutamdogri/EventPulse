#!/usr/bin/env bash
# S12 Stale shard map and control-plane failure. driver.mjs runs one scenario with real ShardRouters whose directory
# connection goes through a proxy the driver can cut; this script runs every variant REPEATS times (order rotated),
# adds a few Prometheus numbers and writes summary.tsv.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh
#         VARIANTS="poll-only down" REPEATS=1 RESULTS_NAME=s12-trial ./run.sh     trial (~2 min)
#         ./run.sh                                                             the experiment (~20 min)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="S12"
RESULTS_NAME="${RESULTS_NAME:-s12-$(date +%Y%m%d-%H%M)}"
REPEATS="${REPEATS:-3}"
VARIANTS="${VARIANTS:-event event-delay poll-only poll-only-nofence down down-hang flip-then-down}"
export FROM="${FROM:-s2}" TO="${TO:-s3}" WRITERS="${WRITERS:-4}" OBSERVERS="${OBSERVERS:-2}" POLL_MS="${POLL_MS:-5000}"
export EVENT_DELAY_MS="${EVENT_DELAY_MS:-2000}" WARM_S="${WARM_S:-10}" DOWN_S="${DOWN_S:-20}" RUN_S="${RUN_S:-40}"
export WRITE_PAUSE_MS="${WRITE_PAUSE_MS:-20}" NEIGHBOUR_PAUSE_MS="${NEIGHBOUR_PAUSE_MS:-50}" PROXY_PORT="${PROXY_PORT:-16532}"
DRIVER_CPUS="${DRIVER_CPUS:-3,9,4,10}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
GAP="${GAP:-8}"
DRY_RUN="${DRY_RUN:-0}"

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY="$OUT/summary.tsv"
TEXTFILE="$REPO/infra/compose/textfile/ep_s12.prom"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[s12 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for v in $VARIANTS; do [[ "$v" =~ ^(event|event-delay|poll-only|poll-only-nofence|down|down-hang|flip-then-down)$ ]] || die "unknown variant '$v'"; done
[ "$RUN_S" -gt $(( WARM_S + DOWN_S + 5 )) ] || die "RUN_S ($RUN_S) must be above WARM_S + DOWN_S + 5 so every run sees the restore"

# ---- 3. Plan -----------------------------------------------------------------------------------------------------
n_v=$(wc -w <<<"$VARIANTS"); n_runs=$(( n_v * REPEATS ))
log "S12 plan: $n_v variants x $REPEATS repeats = $n_runs runs, about $(( n_runs * (RUN_S + GAP + 8) / 60 )) min; results $OUT"
log "  $WRITERS writer + $OBSERVERS observer routers, poll ${POLL_MS} ms; moves $FROM -> $TO at ${WARM_S}s; outages ${DOWN_S}s; runs ${RUN_S}s; event delay ${EVENT_DELAY_MS} ms (event-delay)"
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  rep $r: $(rotate $((r - 1)) $VARIANTS)"; done
  log "DRY_RUN=1: nothing was started or measured"
  exit 0
fi

# ---- 4. Checks and helpers ---------------------------------------------------------------------------------------
for c in node jq python3 curl taskset pnpm ss; do command -v "$c" >/dev/null || die "'$c' not found"; done
set -a; . "$REPO/infra/compose/.env"; set +a
ss -ltn "sport = :$PROXY_PORT" | grep -q LISTEN && die "port $PROXY_PORT (PROXY_PORT) is in use"
log "building @eventpulse/shard-router and @eventpulse/kafka-config (git-ignored dist)"
( cd "$REPO" && pnpm --filter @eventpulse/shard-router --filter @eventpulse/kafka-config build ) >/dev/null 2>&1 || die "build failed"
curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null || die "Prometheus not reachable at $PROM_URL (make up)"
prom() {
  curl -fsS --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode "query=$1" --data-urlencode "time=$2" 2>/dev/null \
    | jq -r '.data.result[0].value[1] // empty' 2>/dev/null | awk '{ if ($1 == "NaN") print ""; else printf "%.6g", $1 }'
}
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }
mkdir -p "$OUT/runs"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
DRIVER_PID=""
cleanup() { [ -n "$DRIVER_PID" ] && kill "$DRIVER_PID" 2>/dev/null || true; rm -f "$TEXTFILE" "$TEXTFILE.tmp"; }
trap cleanup EXIT
trap 'exit 130' INT TERM

{
  echo "experiment: $EXP_ID   date: $(date -Is)"
  echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
  echo "kernel: $(uname -r)   node: $(node -v)"
  echo "settings: REPEATS=$REPEATS VARIANTS=[$VARIANTS]"
  echo "          FROM=$FROM TO=$TO WRITERS=$WRITERS OBSERVERS=$OBSERVERS POLL_MS=$POLL_MS EVENT_DELAY_MS=$EVENT_DELAY_MS"
  echo "          WARM_S=$WARM_S DOWN_S=$DOWN_S RUN_S=$RUN_S WRITE_PAUSE_MS=$WRITE_PAUSE_MS NEIGHBOUR_PAUSE_MS=$NEIGHBOUR_PAUSE_MS PROXY_PORT=$PROXY_PORT"
} > "$OUT/env.txt"

# ---- 5. Runs -------------------------------------------------------------------------------------------------------
for rep in $(seq 1 "$REPEATS"); do
  for v in $(rotate $((rep - 1)) $VARIANTS); do
    testid="s12-$v-n$rep"; st=ok
    log "  $testid"
    t0=$(date +%s)
    taskset -c "$DRIVER_CPUS" node "$HERE/driver.mjs" --variant "$v" --rep "$rep" --out "$OUT/runs/$testid.json" \
      2>"$OUT/runs/$testid.log" >/dev/null &
    DRIVER_PID=$!
    wait "$DRIVER_PID" || st=DRIVER_FAILED
    DRIVER_PID=""
    t1=$(date +%s)
    [ -s "$OUT/runs/$testid.json" ] && st=$(jq -r .verdict "$OUT/runs/$testid.json")
    record "$testid" "control-plane" "$t0" "$t1" "$st"
    if [ -s "$OUT/runs/$testid.json" ]; then
      sleep 3
      W="$(( t1 - t0 ))s"
      python3 "$ANALYZE" jsonrow --json "$OUT/runs/$testid.json" --out "$SUMMARY" \
        --extra "prom_stale_routers_max=$(prom "max_over_time(ep_s12_stale_routers{job=\"node\"}[$W])" "$t1")" \
        --extra "prom_map_age_max_s=$(prom "max(max_over_time(ep_shard_map_age_seconds{job=\"node\",service=~\"s12-.*\"}[$W]))" "$t1")" \
        --extra "prom_refresh_errors=$(prom "sum(increase(ep_shard_map_refresh_total{job=\"node\",service=~\"s12-.*\",result=\"error\"}[$W]))" "$t1")" \
        || log "  WARN: analyze.py failed for $testid"
    else
      log "  WARN: no result for $testid (see $OUT/runs/$testid.log)"
    fi
    sleep "$GAP"
  done
done

[ -s "$SUMMARY" ] && python3 "$ANALYZE" table --all "$SUMMARY"
log "done. Zoom Grafana to the windows in $RUNS_TSV."
