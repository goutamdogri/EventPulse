import { defineConfig } from 'vitest/config';

// Needs ClickHouse with the TEST database migrated (make ch-migrate-test). Settings come from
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
