import { defineConfig } from 'vitest/config';

// Needs the Kafka cluster, Postgres with the test database migrated (make migrate-test), ClickHouse with the test
// database migrated (make ch-migrate-test), Toxiproxy (make toxiproxy) and the built services (pretest:e2e builds
// them). S4-F9: the sink under test is sink-clickhouse and stored data is read from ClickHouse; its test env and
// guard are reused, so the suite refuses any Postgres or ClickHouse database whose name lacks "test".
export default defineConfig({
  test: {
    globals: true,
    include: ['test/**/*.e2e-spec.ts'],
    setupFiles: ['../../services/sink-clickhouse/test/setup-env.ts'],
    fileParallelism: false, // the files share Kafka, Postgres and ClickHouse
    testTimeout: 300_000,
    hookTimeout: 120_000,
  },
});
