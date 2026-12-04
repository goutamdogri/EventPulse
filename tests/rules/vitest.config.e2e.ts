import { defineConfig } from 'vitest/config';

// Needs Kafka, Postgres (test database migrated: make migrate-test), Redis and the schema registry (aggregates.out-value
// registered: make schemas), plus the built services (pretest:e2e). Processes are spawned through the correctness
// suite's lane helpers (admin-api, outbox-relay, rule-engine), so the same test-database guard applies.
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
