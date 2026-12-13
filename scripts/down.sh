#!/usr/bin/env bash
# Stop the services started by make up (ingest-api, admin-api, outbox-relay, sink-clickhouse, processor, query-api, rule-engine, notifier, webhook-sim, realtime-gateway) (scripts/up.sh) (SIGTERM: graceful drain and commit).
# Containers keep running (they are shared with other stages): make kafka-down stops the brokers.
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
for name in realtime-gateway canary deadman tenant-migrator partition-maint directory-relay webhook-sim notifier rule-engine query-api outbox-relay admin-api ingest-api processor sink-clickhouse; do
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
