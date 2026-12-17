#!/usr/bin/env bash
# S5 Modulo vs consistent hashing: hash 1M tenant ids (and 1M random UUIDs) onto 3 nodes, add a 4th, remove one,
# with modulo hashing, the hash ring (256 virtual nodes, the EventPulse default), the ring with 1 point per node, and
# rendezvous hashing; plus a sweep N -> N+1 for N = 1..9. Counts how many keys move and between which nodes.
# No server and no load: the library (packages/hashring) is measured directly by movement.mjs, one process per repeat.
# ONE command runs the whole experiment:  ./run.sh
#
# Usage:  DRY_RUN=1 ./run.sh
#         REPEATS=1 KEYS=100000 RESULTS_NAME=s5-trial ./run.sh     plumbing trial (a few seconds)
#         ./run.sh                                                 the full experiment (~4 min)
set -euo pipefail

# ---- 1. Settings -----------------------------------------------------------------------------------------------
EXP_ID="S5"
RESULTS_NAME="${RESULTS_NAME:-s5-$(date +%Y%m%d-%H%M)}"
REPEATS="${REPEATS:-3}"                       # repeat r: node names r<r>-node-i (r=1: node-i), UUID seed r
KEYS="${KEYS:-1000000}"
SCHEMES="${SCHEMES:-modulo ring ring-v1 rendezvous}"
KEYSETS="${KEYSETS:-tenant uuid}"
SWEEP_MAX="${SWEEP_MAX:-10}"                  # sweep: add N -> N+1 up to this many nodes
CPU="${CPU:-3}"                               # one cpu: lookup ns/op comparable between schemes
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
log() { printf '[s5 %(%H:%M:%S)T] %s\n' -1 "$*"; }

# ---- 3. Plan -----------------------------------------------------------------------------------------------------
n_schemes=$(wc -w <<<"$SCHEMES"); n_keysets=$(wc -w <<<"$KEYSETS")
n_cmp=$(( 4 + SWEEP_MAX - 1 ))
log "S5 plan: $KEYS keys per keyset [$KEYSETS], schemes [$SCHEMES], 4 transitions + $(( SWEEP_MAX - 1 )) sweep steps, cpu $CPU"
log "  $REPEATS repeats x $n_keysets keysets x $n_schemes schemes x $n_cmp comparisons = $(( REPEATS * n_keysets * n_schemes * n_cmp )) rows; about $(( REPEATS * KEYS / 1000000 * 70 / 60 + 1 )) min"
log "  results $OUT"
if [ "$DRY_RUN" = 1 ]; then
  for r in $(seq 1 "$REPEATS"); do log "  repeat $r: node names $([ "$r" = 1 ] && echo node-0.. || echo "r$r-node-0.."), uuid seed $r"; done
  log "DRY_RUN=1: nothing was run"
  exit 0
fi

# ---- 4. Helpers --------------------------------------------------------------------------------------------------
record() { printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$RUNS_TSV"; }

preflight() {
  for c in node python3 taskset; do command -v "$c" >/dev/null || die "'$c' not found"; done
  # movement.mjs imports packages/hashring/dist: build it if a source file is newer than the build
  if [ ! -f "$LIB/dist/index.js" ] || [ -n "$(find "$LIB/src" -name '*.ts' ! -name '*.spec.ts' -newer "$LIB/dist/index.js" | head -1)" ]; then
    log "building packages/hashring (dist missing or older than src)"
    (cd "$REPO" && pnpm --filter @eventpulse/hashring build >/dev/null) || die "pnpm --filter @eventpulse/hashring build failed"
  fi
  curl -fsS --max-time 3 localhost:9100/metrics >/dev/null 2>&1 || log "WARN: node_exporter not reachable on :9100: the dashboard stays empty (the summaries do not need it)"
}

cleanup() { rm -f "$TEXTFILE_DIR"/ep_s5_r*.prom "$TEXTFILE_DIR"/ep_s5_r*.prom.tmp; }
trap cleanup EXIT
trap 'exit 130' INT TERM

env_snapshot() {
  {
    echo "experiment: $EXP_ID   date: $(date -Is)"
    echo "git: $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" status --porcelain | wc -l) uncommitted paths)"
    echo "kernel: $(uname -r)   node: $(node -v)   cpu: $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | xargs) (pinned to cpu $CPU)"
    echo "hashring: $(node -p "require('$LIB/package.json').version") built $(date -r "$LIB/dist/index.js" -Is); DEFAULT_VNODES_PER_WEIGHT=$(grep -o 'DEFAULT_VNODES_PER_WEIGHT = [0-9]*' "$LIB/src/ring.ts" | grep -o '[0-9]*$')"
    echo "settings: REPEATS=$REPEATS KEYS=$KEYS SCHEMES=[$SCHEMES] KEYSETS=[$KEYSETS] SWEEP_MAX=$SWEEP_MAX CPU=$CPU"
  } > "$OUT/env.txt"
}

# ---- 5. Main -----------------------------------------------------------------------------------------------------
preflight
mkdir -p "$OUT/runs" "$TEXTFILE_DIR"
[ -f "$RUNS_TSV" ] || printf 'testid\tphase\tstart_epoch\tend_epoch\tstatus\n' >"$RUNS_TSV"
env_snapshot
for r in $(seq 1 "$REPEATS"); do
  testid="s5-repeat-n$r"; st=ok
  log "  $testid"
  sleep "$GAP"
  t0=$(date +%s)
  taskset -c "$CPU" node "$HERE/movement.mjs" --repeat "$r" --keys "$KEYS" --schemes "$SCHEMES" --keysets "$KEYSETS" \
    --sweep-max "$SWEEP_MAX" --out "$OUT/runs/$testid.jsonl" --textfile "$TEXTFILE_DIR/ep_s5_r$r.prom" --keep-textfile 1 \
    2>>"$OUT/movement.log" || st=FAILED
  t1=$(date +%s)
  record "$testid" repeat "$t0" "$t1" "$st"
  [ "$st" = ok ] || { log "WARN: repeat $r failed (see $OUT/movement.log)"; continue; }
  # transitions and the sweep in two summaries (one table each)
  grep '"phase":"transition"' "$OUT/runs/$testid.jsonl" >"$OUT/runs/$testid.transition.jsonl" || true
  grep '"phase":"sweep"' "$OUT/runs/$testid.jsonl" >"$OUT/runs/$testid.sweep.jsonl" || true
  for p in transition sweep; do
    [ -s "$OUT/runs/$testid.$p.jsonl" ] && python3 "$ANALYZE" jsonrow --all-lines --json "$OUT/runs/$testid.$p.jsonl" --out "$OUT/summary-$p.tsv"
  done
done
log "keeping the result metrics ${HOLD_S}s for Prometheus"; sleep "$HOLD_S"

for f in "$OUT"/summary-transition.tsv "$OUT"/summary-sweep.tsv; do [ -s "$f" ] && { echo; log "$(basename "$f")"; python3 "$ANALYZE" table --all "$f"; }; done
log "done. Grafana: the windows in $RUNS_TSV."
