import { defineConfig } from 'vitest/config';

// Needs ClickHouse with the TEST database migrated (make ch-migrate-test), Kafka, and Postgres (dlq_meta; the test
// database of services/sink-clickhouse/.env.test). Settings come from
// services/sink-clickhouse/.env.test (test/setup-env.ts refuses any database whose name lacks "test").
export default defineConfig({
  test: {
    globals: true,
    include: ['test/**/*.e2e-spec.ts'],
    setupFiles: ['./test/setup-env.ts'],
    fileParallelism: false,
    testTimeout: 120_000,
    hookTimeout: 120_000,
  },
});
