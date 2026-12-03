#!/usr/bin/env bash
# S4-F9: retire the Postgres events sink (consumer-sink, group sink-postgres) on the dev pipeline. One-off.
#
#   scripts/retire-pg-sink.sh                 checks, deletes the old groups, applies migration 0011
#   scripts/retire-pg-sink.sh --force         skips the report check and the drain check (says what it skipped)
#   scripts/retire-pg-sink.sh --dry-run       only the checks (1, 2): changes nothing, exit 0 if it would proceed
#   scripts/retire-pg-sink.sh --drop-archive  DROP TABLE events_stage3_archive (asks first; make pg-drop-archive)
#
# Steps (each one stops the script when it fails):
#   1. The comparison exists: docs/reports/dashboard-query-report.md (W1, artifact 1). The retirement is justified by
#      it; this script does not run it.
#   2. The old sink is drained: group sink-postgres on events.raw AND its retry-tier group sink-postgres-retry on
#      events.retry.{1,2,3} have lag 0 and no active member. A record waiting on a retry tier was committed on
#      events.raw but is not stored yet: retiring now would leave it nowhere. To drain, run the Stage 3 sink from the
#      tag (git worktree add ../ep-stage3 temp-stage-3-complete; make consumer-start there) until both lags are 0.
#      Every record of events.raw is ALSO stored in ClickHouse by sink-clickhouse (its own group, since S4-F1), so
#      the drain only matters for what the Postgres sink still owed Postgres.
#   3. The groups are deleted (sink-postgres, sink-postgres-retry). The retry topics stay one more stage
#      (docs/runbooks/dlq-triage-and-replay.md); kafka-init stops creating them in Stage 5.
#   4. Migration 0011 on the dev database (tools/pg-migrate): events -> events_stage3_archive, tenant_counters and
#      sink_offsets dropped. Undo: make migrate-down (only while the archive exists).
# Needs the Kafka cluster (ep-kafka1) and Postgres (ep-postgres) running; the Node services may run.
set -euo pipefail
cd "$(dirname "$0")/.."
REPORT=docs/reports/dashboard-query-report.md
# Overridable for tests (a throw-away group): PG_SINK_GROUP / PG_SINK_RETRY_GROUP.
GROUP="${PG_SINK_GROUP:-sink-postgres}"
RETRY_GROUP="${PG_SINK_RETRY_GROUP:-sink-postgres-retry}"
K="docker exec ep-kafka1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka1:19092"
FORCE=0 DROP=0 DRY=0
for a in "$@"; do
  case "$a" in
    --force) FORCE=1 ;;
    --drop-archive) DROP=1 ;;
    --dry-run) DRY=1 ;;
    -h|--help) sed -n '2,7p' "$0"; exit 0 ;;
    *) echo "unknown option $a" >&2; exit 64 ;;
  esac
done
set -a; . infra/compose/.env; set +a
psql_dev() { docker exec ep-postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Atqc "$1"; }

if [ "$DROP" = 1 ]; then
  [ "$(psql_dev "select to_regclass('events_stage3_archive') is not null")" = t ] || { echo "no events_stage3_archive in ${POSTGRES_DB}: nothing to drop"; exit 0; }
  rows=$(psql_dev "select count(*) from events_stage3_archive")
  size=$(psql_dev "select pg_size_pretty(pg_total_relation_size('events_stage3_archive'))")
  echo "This DROPS events_stage3_archive in ${POSTGRES_DB}: ${rows} Stage 1-3 events, ${size}. It cannot be undone,"
  echo "and migration 0011 can no longer be rolled back afterwards."
  read -r -p 'Type "events_stage3_archive" to drop it: ' answer
  [ "$answer" = events_stage3_archive ] || { echo "aborted"; exit 1; }
  psql_dev "DROP TABLE events_stage3_archive" && echo "events_stage3_archive dropped"
  exit 0
fi

echo "[1/4] comparison report"
if [ -f "$REPORT" ]; then echo "  ok: $REPORT"
elif [ "$FORCE" = 1 ]; then echo "  SKIPPED (--force): $REPORT is missing"
else echo "  REFUSED: $REPORT is missing. The retirement is justified by the Postgres vs ClickHouse comparison (W1); write it first, or --force."; exit 1; fi

echo "[2/4] the Postgres sink's groups are drained"
# Lag of a group: sum of LAG; a partition never committed ("-") counts its whole log (conservative). Members: CONSUMER-ID.
describe() { $K --describe --group "$1" 2>/dev/null || true; }
# Partition rows only ($3 numeric): the tool also prints notes such as "Consumer group 'x' has no active members."
lag_of() { describe "$1" | awk '$3 ~ /^[0-9]+$/ { if ($6 ~ /^[0-9]+$/) s += $6; else if ($5 ~ /^[0-9]+$/) s += $5 } END { print s+0 }'; }
members_of() { describe "$1" | awk '$3 ~ /^[0-9]+$/ && $7 != "-" && $7 != "" { n++ } END { print n+0 }'; }
exists() { $K --list 2>/dev/null | grep -qx "$1"; }
blocked=0
for g in "$GROUP" "$RETRY_GROUP"; do
  if ! exists "$g"; then echo "  $g: no such group (nothing to drain)"; continue; fi
  lag=$(lag_of "$g"); members=$(members_of "$g")
  echo "  $g: lag $lag, active members $members"
  if [ "$lag" != 0 ] || [ "$members" != 0 ]; then blocked=1; fi
done
if [ "$blocked" = 1 ]; then
  if [ "$FORCE" = 1 ]; then echo "  SKIPPED (--force): records the Postgres sink still owed Postgres stay unwritten there (ClickHouse has every events.raw record)"
  else
    echo "  REFUSED: drain first (lag 0, then stop the old sink so the groups have no member)."
    echo "  The Stage 3 sink: git worktree add ../ep-stage3 temp-stage-3-complete && (cd ../ep-stage3 && pnpm i && make consumer-start)"
    exit 1
  fi
fi

if [ "$DRY" = 1 ]; then
  echo "dry run: the checks pass; a real run would delete $GROUP and $RETRY_GROUP and apply migration 0011 to ${POSTGRES_DB}"
  exit 0
fi

echo "[3/4] delete the groups"
for g in "$GROUP" "$RETRY_GROUP"; do
  if exists "$g"; then $K --delete --group "$g" >/dev/null && echo "  $g deleted"; else echo "  $g: did not exist"; fi
done
echo "  events.retry.{1,2,3} are kept for one more stage (dropped from kafka-init in Stage 5)"

echo "[4/4] migration 0011 (events -> events_stage3_archive) on ${POSTGRES_DB}"
pnpm --filter @eventpulse/pg-migrate migrate:up 2>&1 | grep -vE '^\$|injected env' || true
if [ "$(psql_dev "select to_regclass('events_stage3_archive') is not null")" = t ]; then
  echo "  archived: $(psql_dev "select count(*) from events_stage3_archive") rows in events_stage3_archive"
  echo "  Postgres tables now: $(psql_dev "select string_agg(tablename, ' ' order by tablename) from pg_tables where schemaname = 'public'")"
  echo "done. Drop the archive later with make pg-drop-archive (asks first)."
else
  echo "  FAILED: events_stage3_archive does not exist after the migration"; exit 1
fi
