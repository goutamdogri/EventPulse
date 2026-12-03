import { defineConfig } from 'vitest/config';

// Needs Kafka, Postgres (test database migrated: make migrate-test), Redis and the schema registry, plus the built
// services (pretest:e2e). Processes are spawned through the correctness suite's lane helpers (admin-api, outbox-relay,
// ingest-api with AUTH_SOURCE=postgres), so the same test-database guard applies.
export default defineConfig({
  test: {
    globals: true,
    include: ['test/**/*.e2e-spec.ts'],
    setupFiles: ['../../services/sink-clickhouse/test/setup-env.ts'],
    fileParallelism: false,
    testTimeout: 300_000,
    hookTimeout: 120_000,
  },
});
