#!/usr/bin/env bash
# SIGKILL the sink process listening on a metrics port (a hard crash: no commit, no cleanup). S4-F9: the sink is
# sink-clickhouse (:8030); the processor is :8040.
# Usage: scripts/kill-consumer.sh [PORT]   (default 8030)
set -euo pipefail
PORT="${1:-8030}"
PID=$(ss -ltnp "sport = :$PORT" 2>/dev/null | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2)
[ -n "$PID" ] || { echo "nothing listening on :$PORT"; exit 1; }
kill -KILL "$PID" && echo "SIGKILLed consumer pid $PID (port $PORT)"
