#!/bin/sh
# Stage 6 (step 0): runs once, on the first start of an empty data volume (docker-entrypoint-initdb.d).
# Creates the TEST database next to the dev one ($POSTGRES_DB), so every Stage 6 Postgres has the same pair as
# "postgres" (eventpulse + eventpulse_test). Migrations are applied by tools/pg-migrate (make migrate-all[-test]).
set -eu
if [ -n "${EP_TEST_DB:-}" ]; then
  psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres -c "CREATE DATABASE \"$EP_TEST_DB\""
fi
