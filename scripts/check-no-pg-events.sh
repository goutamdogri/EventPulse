#!/usr/bin/env bash
# S4-F9 guard (make guarantees, CI): nothing may read or write the Postgres `events` table any more. Events live in
# ClickHouse events_raw; the Stage 1-3 table is events_stage3_archive (db/migrations/0011_retire_events.sql).
# Fails on any SQL that names `events` as a table, outside:
#   db/migrations/0001..0011   the history of the table, and the archive migration itself
#   loadtests/k6/stage-{1,2,3} historical experiment code (each run.sh says so in its header)
#   loadtests/k6/stage-4/W1, tools/w1-bench   experiment W1's own `events` table in its own database (pg-bench, db w1)
#   notebook/, docs/, PRDs/, labs/            prose and old labs
set -euo pipefail
cd "$(dirname "$0")/.."
PATTERN='\b(from|into|update|join|table|truncate)[[:space:]]+(public\.)?"?events"?([[:space:]]|$|[;,)])'
hits=$(git ls-files -- '*.ts' '*.js' '*.mjs' '*.sql' '*.sh' '*.py' \
  ':!db/migrations/000*' ':!db/migrations/0010_*' ':!db/migrations/0011_retire_events.sql' \
  ':!loadtests/k6/stage-1/**' ':!loadtests/k6/stage-2/**' ':!loadtests/k6/stage-3/**' \
  ':!loadtests/k6/stage-4/W1/**' ':!tools/w1-bench/**' \
  ':!notebook/**' ':!docs/**' ':!PRDs/**' ':!labs/**' ':!scripts/check-no-pg-events.sh' \
  | xargs -r grep -nEi "$PATTERN" || true)
if [ -n "$hits" ]; then
  echo "check-no-pg-events: FAIL, the Postgres events table is retired (S4-F9); read ClickHouse events_raw instead:"
  echo "$hits"
  exit 1
fi
echo "check-no-pg-events: OK (no reference to the Postgres events table outside the archive migration and history)"
