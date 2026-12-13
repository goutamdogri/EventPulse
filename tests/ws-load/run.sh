#!/usr/bin/env bash
# Stage 9 step 9.4: gateway load and soak runs on one laptop. Needs `make up` (Kafka, schema registry, Redis) and k6.
#
#   tests/ws-load/run.sh ramp        connections per node: 1k -> 5k -> 10k (STEPS, RAMP, HOLD), stops at the first failure
#   tests/ws-load/run.sh soak        CONNS (500) connections for DURATION (60m); SPIKE=1 adds x100 for 60 s in the middle
#
# What it starts, all its own and all stopped at the end:
#   - tools/agg-flood -> aggregates.synthetic at RATE (2000/s) over TENANTS (200) x TYPES (20) x WINDOWS (5) cells
#   - a gateway on :8139 (gw-load): GW_SYNTHETIC_TOPIC on, a fresh ticket key for this run only (REALTIME_TICKET_KEYS
#     k6:<random>, never printed: k6 gets it in its environment), connection limits raised for one client IP
#     (every k6 connection comes from 127.0.0.1), GW_PERMESSAGE_DEFLATE=$DEFLATE (off), fd limit raised, warm-up horizon
#     65 min (the 60 retained 1m windows; the synthetic topic holds every run of the day until compaction)
#   - GW_NODE_ARGS: extra node flags for the gateway (e.g. "--cpu-prof --cpu-prof-dir=$PWD/.run/ws-load")
#   - scripts/gw-sample.sh every 10 s (gateway and k6 CPU), then `agg-flood report` on its CSV
# Everything lands in .run/ws-load/<mode>-<time>/: k6 summary, CSV, trend, gateway log and /metrics at the end.
set -Eeuo pipefail
cd "$(dirname "$0")/../.."
MODE=${1:-}
case "$MODE" in ramp|soak) ;; *) sed -n '2,6p' "$0" | sed 's/^# \{0,1\}//'; exit 64 ;; esac
command -v k6 >/dev/null || { echo "k6 not found (https://grafana.com/docs/k6/latest/set-up/install-k6/)"; exit 1; }
PORT=${PORT:-8139}
RATE=${RATE:-2000/s}
TENANTS=${TENANTS:-200}
DEFLATE=${DEFLATE:-off}
RUN_ID="$MODE-$(date +%Y%m%d-%H%M%S)${LABEL:+-$LABEL}"
OUT=".run/ws-load/$RUN_ID"
mkdir -p "$OUT"
ss -ltn | grep -q ":$PORT " && { echo ":$PORT is in use"; exit 1; }
[ -f services/realtime-gateway/dist/main.js ] || { echo "build the gateway first: make realtime-build"; exit 1; }

pids=()
cleanup() {
  for p in "${pids[@]}"; do kill -TERM "$p" 2>/dev/null || true; done
  for p in "${pids[@]}"; do for _ in $(seq 1 30); do kill -0 "$p" 2>/dev/null || break; sleep 0.5; done; done
}
trap cleanup EXIT

# BACKFILL (60): every cell of the last 60 minutes first, so the gateway's state is at its retained size from the
# start (1m windows, 60 kept): otherwise it grows for an hour as windows roll, which a soak would read as a leak
flood_args=(--rate "$RATE" --tenants "$TENANTS" --types "${TYPES:-20}" --windows "${WINDOWS:-5}" --backfill "${BACKFILL:-60}")
if [ "$MODE" = soak ] && [ "${SPIKE:-0}" = 1 ]; then
  # x100 for 60 s in the middle of the run (DURATION in s, m or h)
  d=${DURATION:-60m}
  case "$d" in *h) secs=$(( ${d%h} * 3600 )) ;; *m) secs=$(( ${d%m} * 60 )) ;; *s) secs=${d%s} ;; *) echo "DURATION: use s, m or h"; exit 64 ;; esac
  flood_args+=(--spike-at "$(( secs / 2 ))s" --spike-x "${SPIKE_X:-100}" --spike-for 60s)
fi
echo "[1/4] agg-flood ${flood_args[*]}"
node --env-file-if-exists=infra/compose/.env tools/agg-flood/src/cli.ts run "${flood_args[@]}" >"$OUT/agg-flood.log" 2>&1 &
pids+=($!)
for _ in $(seq 1 180); do grep -q "agg-flood ->" "$OUT/agg-flood.log" && break; sleep 1; done
grep -q "agg-flood ->" "$OUT/agg-flood.log" || { cat "$OUT/agg-flood.log"; exit 1; }

echo "[2/4] gateway gw-load on :$PORT (deflate $DEFLATE)"
TICKET_KEY=$(openssl rand -base64 32)
(
  cd services/realtime-gateway
  ulimit -n "$(ulimit -Hn)" 2>/dev/null || true
  PORT=$PORT GW_INSTANCE_ID=gw-load REALTIME_TICKET_KEYS="k6:$TICKET_KEY" GW_SYNTHETIC_TOPIC=aggregates.synthetic \
    GW_MAX_CONNECTIONS=${GW_MAX_CONNECTIONS:-50000} GW_MAX_CONN_PER_TENANT=50000 \
    GW_CONNECT_RATE_PER_TENANT=10000 GW_CONNECT_BURST_PER_TENANT=10000 GW_CONNECT_RATE_PER_IP=100000 GW_CONNECT_BURST_PER_IP=100000 \
    GW_WARMUP_HORIZON_MS=3900000 GW_PERMESSAGE_DEFLATE=$DEFLATE GW_DRAIN_GRACE_MS=0 GW_DRAIN_MS=0 GW_REVOCATION=off \
    exec node ${GW_NODE_ARGS:-} --env-file=.env dist/main.js
) >"$OUT/gateway.log" 2>&1 &
gwpid=$!
pids+=($gwpid)
for _ in $(seq 1 120); do curl -sf "localhost:$PORT/readyz" >/dev/null && break; sleep 1; done
curl -sf "localhost:$PORT/readyz" >/dev/null || { echo "gateway not ready, see $OUT/gateway.log"; exit 1; }

echo "[3/4] k6 $MODE"
script=tests/ws-load/ws-connect-ramp.js
[ "$MODE" = soak ] && script=tests/ws-load/ws-soak.js
ulimit -n "$(ulimit -Hn)" 2>/dev/null || true
WS_COMPRESSION=$([ "$DEFLATE" = on ] && echo deflate) TICKET_KEY=$TICKET_KEY GW_WS="ws://localhost:$PORT/v1/realtime/ws" TENANTS=$TENANTS \
  k6 run --quiet --summary-export "$OUT/k6-summary.json" "$script" >"$OUT/k6.log" 2>&1 &
k6pid=$!
INTERVAL=${INTERVAL:-10} scripts/gw-sample.sh "$gwpid" "$PORT" "$OUT/samples.csv" "$k6pid" &
pids+=($!)
k6rc=0
wait "$k6pid" || k6rc=$?
curl -s "localhost:$PORT/metrics" >"$OUT/metrics-end.txt" || true

echo "[4/4] report"
last=50
[ "$MODE" = ramp ] && last=1000
node tools/agg-flood/src/cli.ts report "$OUT/samples.csv" --last "$last" --out "$OUT/trend.json" >/dev/null || true
grep -vE "^\s*$|was stopped because the VU iteration|No script iterations" "$OUT/k6.log" | tail -n 45
echo "k6 exit $k6rc; results in $OUT"
exit 0
