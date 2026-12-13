#!/usr/bin/env bash
# Stop the services started by make up (ingest-api, admin-api, outbox-relay, sink-clickhouse, processor, query-api, rule-engine, notifier, webhook-sim, realtime-gateway-1..4) (scripts/up.sh) (SIGTERM: graceful drain and commit).
# Containers keep running (they are shared with other stages): make kafka-down stops the brokers.
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
# Stage 9 step 8: the gateway instances first, all at once (each drains for up to GW_SHUTDOWN_TIMEOUT_MS, 25 s: grace,
# then goaway and closes spread over GW_DRAIN_MS; one after the other would take minutes)
gw=()
for f in .run/realtime-gateway-*.pid; do
  [ -f "$f" ] || continue
  pid=$(cat "$f"); name=$(basename "$f" .pid)
  if kill -0 "$pid" 2>/dev/null; then kill -TERM "$pid"; gw+=("$name:$pid"); else echo "$name: not running"; rm -f "$f"; fi
done
for x in "${gw[@]}"; do
  name=${x%%:*}; pid=${x##*:}
  for _ in $(seq 1 60); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
  kill -0 "$pid" 2>/dev/null && { echo "$name did not stop in 30 s, sending SIGKILL"; kill -KILL "$pid"; }
  echo "$name stopped"; rm -f ".run/$name.pid"
done
for name in canary deadman tenant-migrator partition-maint directory-relay webhook-sim notifier rule-engine query-api outbox-relay admin-api ingest-api processor sink-clickhouse; do
  f=".run/$name.pid"
  [ -f "$f" ] || { echo "$name: not started by make up"; continue; }
  pid=$(cat "$f")
  if kill -0 "$pid" 2>/dev/null; then
    kill -TERM "$pid"
    for _ in $(seq 1 30); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
    kill -0 "$pid" 2>/dev/null && { echo "$name did not stop in 15 s, sending SIGKILL"; kill -KILL "$pid"; }
    echo "$name stopped"
  else
    echo "$name: not running"
  fi
  rm -f "$f"
done
