#!/usr/bin/env bash
# Seed the `tenants` table (S3-F4) from the API keys ingest-api knows (API_KEYS in services/ingest-api/.env, or the
# API_KEYS environment variable). Idempotent. Uses DATABASE_URL of services/admin-api/.env (else sink-clickhouse's).
set -euo pipefail
cd "$(dirname "$0")/.."
envfile=services/admin-api/.env
[ -f "$envfile" ] || envfile=services/sink-clickhouse/.env
pnpm --filter @eventpulse/admin-api build >/dev/null
node --env-file="$envfile" services/admin-api/dist/seed.js
# S6-F5 (step 5c): the seeded tenants live on the core database (s1): place them there and index their keys
# (shard-migrator bootstrap, idempotent; the directory must be migrated: make up does it before)
node --env-file-if-exists=infra/compose/.env tools/shard-migrator/src/cli.ts bootstrap >/dev/null || echo "seed-tenants: shard-migrator bootstrap failed (directory down?): the tenants have no placement yet"
