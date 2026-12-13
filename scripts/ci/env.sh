#!/usr/bin/env bash
# Stage 7 step 7a: the env files the integration suites read, for a CI runner (a fresh clone has only the
# *.env.example files, whose required values are empty). Every value here is a throw-away for containers that live
# as long as one CI job: none is a secret, none is used anywhere else.
#
#   scripts/ci/env.sh          writes each file only when it is MISSING (a developer's own files are never touched)
#   FORCE=1 scripts/ci/env.sh  overwrites (CI only)
#
# Files: infra/compose/.env (the compose data plane), services/sink-clickhouse/.env.test (Postgres + ClickHouse test
# databases: pg-migrate, ch-migrate and every *.int / *.e2e setup read it), services/ingest-api/.env.test and
# services/query-api/.env.test (tests/lifecycle).
set -euo pipefail
cd "$(dirname "$0")/../.."

PG_PASSWORD=eventpulse            # the test URLs of the suites use eventpulse:eventpulse
CH_PASSWORD=ci-clickhouse-writer
CH_READER_PASSWORD=ci-clickhouse-reader
CH_QUERY_PASSWORD=ci-clickhouse-query
CI_API_KEY=ci-key-0123456789abcdef

write() { # path, content on stdin
  if [ -f "$1" ] && [ "${FORCE:-0}" != 1 ]; then echo "  keep  $1 (exists)"; cat >/dev/null; return; fi
  cat >"$1"; echo "  wrote $1"
}

write infra/compose/.env <<EOF
GRAFANA_RENDERER_TOKEN=ci-renderer-token
POSTGRES_USER=eventpulse
POSTGRES_PASSWORD=$PG_PASSWORD
POSTGRES_DB=eventpulse
KAFKA_CLUSTER_ID=b2e93x1gR3mdc1s04nVkNg
CLICKHOUSE_DB=eventpulse
CLICKHOUSE_USER=eventpulse
CLICKHOUSE_PASSWORD=$CH_PASSWORD
CLICKHOUSE_READER_PASSWORD=$CH_READER_PASSWORD
CLICKHOUSE_QUERY_API_PASSWORD=$CH_QUERY_PASSWORD
# a GitHub-hosted runner: 4 vCPU, 16 GB
CH_CPUS=2
CH_MEM=3g
EOF

write services/sink-clickhouse/.env.test <<EOF
DATABASE_URL=postgres://eventpulse:$PG_PASSWORD@localhost:6432/eventpulse_test
DATABASE_URL_DIRECT=postgres://eventpulse:$PG_PASSWORD@localhost:5434/eventpulse_test
CLICKHOUSE_URL=http://localhost:8123
CLICKHOUSE_USER=eventpulse
CLICKHOUSE_PASSWORD=$CH_PASSWORD
CLICKHOUSE_DB=eventpulse_test
EOF

write services/ingest-api/.env.test <<EOF
DATABASE_URL=postgres://eventpulse:$PG_PASSWORD@localhost:6432/eventpulse
API_KEYS=$CI_API_KEY:ci-tenant
EOF

write services/query-api/.env.test <<EOF
DATABASE_URL=postgres://eventpulse:$PG_PASSWORD@localhost:6432/eventpulse_test
CLICKHOUSE_URL=http://localhost:8123
CLICKHOUSE_DB=eventpulse_test
CLICKHOUSE_QUERY_USER=query_api
CLICKHOUSE_QUERY_PASSWORD=$CH_QUERY_PASSWORD
CURSOR_SECRET=ci-cursor-secret-0123456789
EOF
