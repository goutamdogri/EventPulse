#!/usr/bin/env bash
# pg-activity-exporter.sh - what the Postgres backends are doing, once a second, for node_exporter's textfile collector
#
# Why (added for S1, connection storm): postgres-exporter needs a Prometheus scrape job per database and depends on
# the runtime stack. S1 has its own short-lived Postgres (pg-s1), and the question there is "what are the 1000
# backends doing": running on a CPU, waiting for a lock, waiting for the WAL flush, or idle waiting for their client.
# pg_stat_activity answers that. I sample it like listen-queue-exporter.sh samples the accept queue.
#
# Output file: <textfile dir>/<OUT_NAME>, default ep_pg_activity.prom
#   ep_pg_activity_backends{state}                  client backends by state (active, idle, idle in transaction ...)
#   ep_pg_activity_active_waits{wait_type,wait_event}  ACTIVE client backends by what they wait on right now.
#                                                   wait_type="CPU" means no wait event: running, or runnable and
#                                                   waiting for the scheduler (Postgres cannot tell those apart)
#   ep_pg_activity_xact_total{result}               pg_stat_database xact_commit / xact_rollback of PGDATABASE (counter)
#   ep_pg_activity_max_connections                  the server's max_connections
# Every series has db="<PGDATABASE>".
#
# Usage:  PGHOST=... PGPORT=5432 PGUSER=... PGPASSWORD=... PGDATABASE=s1 infra/scripts/pg-activity-exporter.sh &
# Env:    the usual libpq PG* variables (host psql is used), INTERVAL (default 1 s), TEXTFILE_DIR, OUT_NAME
#
# Cost: one new connection per sample (psql connects, runs one query, exits), so the server forks one backend per
# second and its own sample sees itself (excluded with pg_backend_pid()). A wait-event sample is a snapshot: a
# backend waiting 0.1 ms for a lock is rarely caught, a backend waiting 50 ms is caught often. The counts are a
# sampled picture, not exact totals.
set -u
INTERVAL="${INTERVAL:-1}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TEXTFILE_DIR="${TEXTFILE_DIR:-$HERE/../compose/textfile}"
OUT="$TEXTFILE_DIR/${OUT_NAME:-ep_pg_activity.prom}"
: "${PGDATABASE:?set PGDATABASE (and PGHOST, PGPORT, PGUSER, PGPASSWORD)}"
command -v psql >/dev/null || { echo "psql not found" >&2; exit 1; }
mkdir -p "$TEXTFILE_DIR"
# On exit remove the file, so Grafana shows a gap instead of a frozen last value.
trap 'rm -f "$OUT" "$OUT.tmp"; exit 0' INT TERM EXIT
echo "pg-activity-exporter: ${PGHOST:-local}:${PGPORT:-5432}/$PGDATABASE -> $OUT every ${INTERVAL}s" >&2

# The query prints the finished textfile lines itself, so the loop only writes them out.
# backend_type = 'client backend' leaves out the checkpointer, WAL writer, autovacuum ... (they are not connections).
read -r -d '' SQL <<'EOSQL'
WITH a AS (
  SELECT coalesce(state, 'unknown') AS state, wait_event_type, wait_event
  FROM pg_stat_activity
  WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()
)
SELECT format('ep_pg_activity_backends{db="%s",state="%s"} %s', current_database(), state, count(*))
  FROM a GROUP BY state
UNION ALL
SELECT format('ep_pg_activity_active_waits{db="%s",wait_type="%s",wait_event="%s"} %s', current_database(),
              coalesce(wait_event_type, 'CPU'), coalesce(wait_event, 'CPU'), count(*))
  FROM a WHERE state = 'active' GROUP BY wait_event_type, wait_event
UNION ALL
SELECT format('ep_pg_activity_xact_total{db="%s",result="commit"} %s', datname, xact_commit)
  FROM pg_stat_database WHERE datname = current_database()
UNION ALL
SELECT format('ep_pg_activity_xact_total{db="%s",result="rollback"} %s', datname, xact_rollback)
  FROM pg_stat_database WHERE datname = current_database()
UNION ALL
SELECT format('ep_pg_activity_max_connections{db="%s"} %s', current_database(), current_setting('max_connections'));
EOSQL

while :; do
  # -A unaligned, -t tuples only (no header/footer), -X ignore ~/.psqlrc; connect_timeout so a dead server does not
  # hang the loop. On failure the file is removed (gap in Grafana) instead of keeping old numbers.
  if lines=$(PGCONNECT_TIMEOUT=2 psql -XAt -v ON_ERROR_STOP=1 -c "$SQL" 2>/dev/null); then
    # The text format wants each metric's "# TYPE" line right before its first sample, so add it whenever the
    # metric name changes (the query returns each metric's lines together).
    printf '%s\n' "$lines" | awk '{ n = $0; sub(/\{.*/, "", n); sub(/ .*/, "", n)
        if (n != prev) { print "# TYPE " n " " (n ~ /_total$/ ? "counter" : "gauge"); prev = n }
        print }' > "$OUT.tmp" && mv "$OUT.tmp" "$OUT"   # write then rename: node_exporter never reads half a file
  else
    rm -f "$OUT"
  fi
  sleep "$INTERVAL"
done
