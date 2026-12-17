#!/usr/bin/env bash
# S11 Skewed tenant sizes and pinning. Each run places N tenants on the Postgres shards through the real ShardRouter
# (ring only, or ring plus directory overrides that pin the heavy tenants), then sends Zipf-distributed transactions
# over them and measures tenants per shard vs load per shard. driver.mjs does one run; this script runs the matrix,
# adds Prometheus numbers (hot shard by the router's own counter, transactions per shard database) and writes
# summary.tsv.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh
#         ZIPFS="1.2" VARIANTS="ring pinned" REPEATS=1 RUN_S=30 RESULTS_NAME=s11-trial ./run.sh     trial (~2 min)
#         ./run.sh                                                                              the experiment (~26 min)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="S11"
RESULTS_NAME="${RESULTS_NAME:-s11-$(date +%Y%m%d-%H%M)}"
REPEATS="${REPEATS:-3}"
ZIPFS="${ZIPFS:-0 1.0 1.2}"                    # Zipf exponent of the load over the tenants (0 = every tenant the same)
VARIANTS="${VARIANTS:-ring pinned}"
export TENANTS="${TENANTS:-120}" RATE="${RATE:-1500}" RUN_S="${RUN_S:-60}" MEASURE_FROM_S="${MEASURE_FROM_S:-15}"
export INFLIGHT="${INFLIGHT:-64}" HEAVY_SHARE="${HEAVY_SHARE:-0.02}" PIN_MAX="${PIN_MAX:-10}"
DRIVER_CPUS="${DRIVER_CPUS:-3,9,4,10}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
GAP="${GAP:-10}"
DRY_RUN="${DRY_RUN:-0}"

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
SUMMARY="$OUT/summary.tsv"
TEXTFILE="$REPO/infra/compose/textfile/ep_s11.prom"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[s11 %(%H:%M:%S)T] %s\n' -1 "$*"; }
rotate() { local n=$1; shift; local a=($@) i; for i in "${!a[@]}"; do printf '%s ' "${a[$(( (i + n) % ${#a[@]} ))]}"; done; }
for v in $VARIANTS; do [[ "$v" =~ ^(ring|pinned)$ ]] || die "unknown variant '$v' (ring | pinned)"; done
for z in $ZIPFS; do [[ "$z" =~ ^[0-9]+(\.[0-9]+)?$ ]] || die "Zipf exponent must be a number, got '$z'"; done

# ---- 3. Plan: every (zipf, variant) pair per repeat, the order rotated per repeat --------------------------------
CELLS=(); for z in $ZIPFS; do for v in $VARIANTS; do CELLS+=("$z:$v"); done; done
n_runs=$(( ${#CELLS[@]} * REPEATS ))
log "S11 plan: ${#CELLS[@]} cells x $REPEATS repeats = $n_runs runs, about $(( n_runs * (RUN_S + GAP + 15) / 60 )) min; results $OUT"
log "  $TENANTS tenants, $RATE tx/s for ${RUN_S}s (measured from ${MEASURE_FROM_S}s), at most $INFLIGHT open; pins: share >= $HEAVY_SHARE, at most $PIN_MAX"
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  rep $r: $(rotate $((r - 1)) "${CELLS[@]}")"; done
  log "DRY_RUN=1: nothing was started or measured"
  exit 0
fi

# ---- 4. Checks and helpers ---------------------------------------------------------------------------------------
for c in node jq python3 curl taskset pnpm; do command -v "$c" >/dev/null || die "'$c' not found"; done
set -a; . "$REPO/infra/compose/.env"; set +a
log "building @eventpulse/shard-router (git-ignored dist)"
( cd "$REPO" && pnpm --filter @eventpulse/shard-router build ) >/dev/null 2>&1 || die "shard-router build failed"
curl -fsS --max-time 3 "$PROM_URL/-/ready" >/dev/null || die "Prometheus not reachable at $PROM_URL (make up)"
prom() {
  curl -fsS --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode "query=$1" --data-urlencode "time=$2" 2>/dev/null \
    | jq -r '.data.result[0].value[1] // empty' 2>/dev/null | awk '{ if ($1 == "NaN") print ""; else printf "%.6g", $1 }'
}
prom_label() {
  curl -fsS --max-time 5 "$PROM_URL/api/v1/query" --data-urlencode "query=$1" --data-urlencode "time=$3" 2>/dev/null \
    | jq -r --arg l "$2" '.data.result[0].metric[$l] // empty' 2>/dev/null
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
  echo "settings: REPEATS=$REPEATS ZIPFS=[$ZIPFS] VARIANTS=[$VARIANTS] TENANTS=$TENANTS RATE=$RATE RUN_S=$RUN_S MEASURE_FROM_S=$MEASURE_FROM_S"
  echo "          INFLIGHT=$INFLIGHT HEAVY_SHARE=$HEAVY_SHARE PIN_MAX=$PIN_MAX driver cpus $DRIVER_CPUS GAP=$GAP"
} > "$OUT/env.txt"

# ---- 5. Runs -------------------------------------------------------------------------------------------------------
# The shard databases' own transaction rates: s1 is the core Postgres (job postgres), s2.. are pg-shard-N
# (job postgres-stage6). They also count everything else the dev stack does, so they are a cross-check only.
XACT_S1='sum(rate(pg_stat_database_xact_commit{job="postgres",datname="eventpulse"}[W]))'
XACT_SN='sum(rate(pg_stat_database_xact_commit{job="postgres-stage6",instance=~"pg-shard-N:.*",datname="eventpulse"}[W]))'
for rep in $(seq 1 "$REPEATS"); do
  for cell in $(rotate $((rep - 1)) "${CELLS[@]}"); do
    z="${cell%%:*}"; v="${cell##*:}"
    testid="s11-$v-z$z-n$rep"; st=ok
    log "  $testid"
    t0=$(date +%s)
    taskset -c "$DRIVER_CPUS" node "$HERE/driver.mjs" --variant "$v" --zipf "$z" --rep "$rep" --out "$OUT/runs/$testid.json" \
      2>"$OUT/runs/$testid.log" >/dev/null &
    DRIVER_PID=$!
    wait "$DRIVER_PID" || st=DRIVER_FAILED
    DRIVER_PID=""
    t1=$(date +%s)
    [ -s "$OUT/runs/$testid.json" ] && st=$(jq -r .verdict "$OUT/runs/$testid.json")
    record "$testid" "load" "$t0" "$t1" "$st"
    if [ -s "$OUT/runs/$testid.json" ]; then
      sleep 6   # one more scrape of the final textfile
      W="$(( RUN_S - MEASURE_FROM_S ))s"; e=$(( t1 - 2 ))
      RT='sum by (shard) (rate(ep_shard_route_total{job="node",kind="txn"}['"$W"']))'
      x1=$(prom "${XACT_S1//W/$W}" "$e"); x2=$(prom "$(sed "s/N/2/; s/\[W\]/[$W]/" <<<"$XACT_SN")" "$e"); x3=$(prom "$(sed "s/N/3/; s/\[W\]/[$W]/" <<<"$XACT_SN")" "$e")
      python3 "$ANALYZE" jsonrow --json "$OUT/runs/$testid.json" --out "$SUMMARY" \
        --extra "prom_hot_shard=$(prom_label "topk(1, $RT)" shard "$e")" \
        --extra "prom_route_skew=$(prom "max($RT) / avg($RT)" "$e")" \
        --extra "prom_tx_p99_hot_ms=$(prom "1000 * histogram_quantile(0.99, sum by (le) (rate(ep_s11_tx_seconds_bucket{job=\"node\",shard=\"$(jq -r .hot_shard "$OUT/runs/$testid.json")\"}[$W])))" "$e")" \
        --extra "xact_s1=$x1" --extra "xact_s2=$x2" --extra "xact_s3=$x3" \
        || log "  WARN: analyze.py failed for $testid"
    else
      log "  WARN: no result for $testid (see $OUT/runs/$testid.log)"
    fi
    sleep "$GAP"
  done
done

[ -s "$SUMMARY" ] && python3 "$ANALYZE" table --all "$SUMMARY"
log "done. Zoom Grafana to the windows in $RUNS_TSV."
