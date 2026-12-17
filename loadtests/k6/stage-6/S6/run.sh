#!/usr/bin/env bash
# S6 Virtual node sweep and weights: the hash ring of packages/hashring with 1, 16, 64, 128, 256, 1024, 4096 virtual
# nodes (points) per node, 2..10 nodes, 1M tenant ids: balance (max/avg, min/avg, stddev/avg), lookup ns, memory,
# build time, and how evenly the old nodes give keys to a new one; then a node "big" of weight 0.5 / 2 / 4 next to
# three nodes of weight 1: its share, the keys moved when it joins and when its weight goes up by 1 (ring vs
# rendezvous). No server and no load: sweep.mjs measures the library directly, one process per repeat.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh
#         REPEATS=1 KEYS=100000 HOLD_S=0 RESULTS_NAME=s6-trial ./run.sh     plumbing trial (a few seconds)
#         ./run.sh                                                           the full experiment (~3 min)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="S6"
RESULTS_NAME="${RESULTS_NAME:-s6-$(date +%Y%m%d-%H%M)}"
REPEATS="${REPEATS:-3}"                       # repeat r: node names r<r>-node-i (r=1: node-i)
KEYS="${KEYS:-1000000}"
VNODES="${VNODES:-1 16 64 128 256 1024 4096}"
N_MIN="${N_MIN:-2}"; N_MAX="${N_MAX:-10}"
TIMED_N="${TIMED_N:-4 10}"                    # node counts at which lookup ns is measured
WEIGHTS="${WEIGHTS:-0.5 2 4}"                 # weight of the node "big" next to three nodes of weight 1
PARTS="${PARTS:-sweep weights}"
CPU="${CPU:-3}"                               # one cpu: lookup ns comparable between vnode counts
HOLD_S="${HOLD_S:-20}"                        # keep the result metrics this long after the last repeat (scrapes)
GAP="${GAP:-2}"
DRY_RUN="${DRY_RUN:-0}"

# ---- 2. Paths ----------------------------------------------------------------------------------------------------
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K6_DIR="$(dirname "$(dirname "$HERE")")"
REPO="$(cd "$K6_DIR/../.." && pwd)"
ANALYZE="$K6_DIR/analyze.py"
TEXTFILE_DIR="$REPO/infra/compose/textfile"
OUT="$HERE/results/$RESULTS_NAME"
RUNS_TSV="$OUT/runs.tsv"
LIB="$REPO/packages/hashring"

die() { echo "ERROR: $*" >&2; exit 1; }
log() { printf '[s6 %(%H:%M:%S)T] %s\n' -1 "$*"; }
for p in $PARTS; do [[ "$p" =~ ^(sweep|weights)$ ]] || die "unknown part '$p'"; done

# ---- 3. Plan -----------------------------------------------------------------------------------------------------
n_v=$(wc -w <<<"$VNODES"); n_w=$(wc -w <<<"$WEIGHTS")
rows=0
[[ " $PARTS " == *" sweep "* ]] && rows=$(( rows + n_v * (N_MAX - N_MIN + 1) ))
[[ " $PARTS " == *" weights "* ]] && rows=$(( rows + n_w * (n_v + 1) ))
log "S6 plan: $KEYS tenant ids, vnodes [$VNODES], $N_MIN..$N_MAX nodes (lookup timed at [$TIMED_N]), weights [$WEIGHTS], parts [$PARTS], cpu $CPU"
log "  $REPEATS repeats x $rows rows = $(( REPEATS * rows )) rows; about $(( REPEATS * KEYS / 1000000 * 50 / 60 + 1 )) min"
log "  results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  repeat $r: node names $([ "$r" = 1 ] && echo 'node-0.., big' || echo "r$r-node-0.., r$r-big")"; done
  log "DRY_RUN=1: nothing was run"
  exit 0
fi

# ---- 4. Helpers --------------------------------------------------------------------------------------------------
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

preflight() {
  for c in node python3 taskset; do command -v "$c" >/dev/null || die "'$c' not found"; done
  # sweep.mjs imports packages/hashring/dist: build it if a source file is newer than the build
  if [ ! -f "$LIB/dist/index.js" ] || [ -n "$(find "$LIB/src" -name '*.ts' ! -name '*.spec.ts' -newer "$LIB/dist/index.js" | head -1)" ]; then
    log "building packages/hashring (dist missing or older than src)"
    (cd "$REPO" && pnpm --filter @eventpulse/hashring build >/dev/null) || die "pnpm --filter @eventpulse/hashring build failed"
  fi
  curl -fsS --max-time 3 localhost:9100/metrics >/dev/null 2>&1 || log "WARN: node_exporter not reachable on :9100: the dashboard stays empty (the summaries do not need it)"
}

cleanup() { rm -f "$TEXTFILE_DIR"/ep_s6_r*.prom "$TEXTFILE_DIR"/ep_s6_r*.prom.tmp; }
trap cleanup EXIT
trap 'exit 130' INT TERM

env_snapshot() {
  {
    echo "experiment: $EXP_ID   date: $(date -Is)"
    echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
    echo "kernel: $(uname -r)   node: $(node -v)   cpu: $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | xargs) (pinned to cpu $CPU)"
    echo "caches: $(lscpu 2>/dev/null | grep -E '^L[123]' | tr -s ' ' | tr '\n' ';')"
    echo "hashring: built $(date -r "$LIB/dist/index.js" -Is); DEFAULT_VNODES_PER_WEIGHT=$(grep -o 'DEFAULT_VNODES_PER_WEIGHT = [0-9]*' "$LIB/src/ring.ts" | grep -o '[0-9]*$')"
    echo "settings: REPEATS=$REPEATS KEYS=$KEYS VNODES=[$VNODES] N=$N_MIN..$N_MAX TIMED_N=[$TIMED_N] WEIGHTS=[$WEIGHTS] PARTS=[$PARTS] CPU=$CPU"
  } > "$OUT/env.txt"
}

# ---- 5. Main -----------------------------------------------------------------------------------------------------
preflight
mkdir -p "$OUT/runs" "$TEXTFILE_DIR"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
env_snapshot
for r in $(seq 1 "$REPEATS"); do
  testid="s6-repeat-n$r"; st=ok
  log "  $testid"
  sleep "$GAP"
  t0=$(date +%s)
  taskset -c "$CPU" node "$HERE/sweep.mjs" --repeat "$r" --keys "$KEYS" --vnodes "$VNODES" --n-min "$N_MIN" --n-max "$N_MAX" \
    --timed-n "$TIMED_N" --weights "$WEIGHTS" --parts "$PARTS" --out "$OUT/runs/$testid.jsonl" \
    --textfile "$TEXTFILE_DIR/ep_s6_r$r.prom" --keep-textfile 1 2>>"$OUT/sweep.log" || st=FAILED
  t1=$(date +%s)
  record "$testid" repeat "$t0" "$t1" "$st"
  [ "$st" = ok ] || { log "WARN: repeat $r failed (see $OUT/sweep.log)"; continue; }
  for p in sweep weights; do
    grep "\"phase\":\"$p\"" "$OUT/runs/$testid.jsonl" >"$OUT/runs/$testid.$p.jsonl" || true
    [ -s "$OUT/runs/$testid.$p.jsonl" ] && python3 "$ANALYZE" jsonrow --all-lines --json "$OUT/runs/$testid.$p.jsonl" --out "$OUT/summary-$p.tsv"
  done
done
log "keeping the result metrics ${HOLD_S}s for Prometheus"; sleep "$HOLD_S"

for f in "$OUT"/summary-sweep.tsv "$OUT"/summary-weights.tsv; do [ -s "$f" ] && { echo; log "$(basename "$f")"; python3 "$ANALYZE" table --all "$f"; }; done
log "done. Grafana: the windows in $RUNS_TSV."
