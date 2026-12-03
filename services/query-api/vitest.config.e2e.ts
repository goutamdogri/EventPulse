import { defineConfig } from 'vitest/config';

// Needs ClickHouse (eventpulse_test migrated: make ch-migrate-test, with the query_api user) and the Postgres test
// database (make migrate-test: api_keys). Settings: services/query-api/.env.test (+ the writer of sink-clickhouse's).
export default defineConfig({
  test: { globals: true, include: ['test/**/*.e2e-spec.ts'], setupFiles: ['./test/setup-env.ts'], fileParallelism: false, testTimeout: 120_000, hookTimeout: 120_000 },
});
