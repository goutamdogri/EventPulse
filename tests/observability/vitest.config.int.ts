import { defineConfig } from 'vitest/config';

// Stage 7 step 2a. Needs the pipeline running (make up: its services are scraped as they are) plus what the spawned
// processes need (the compose stack, test databases, built services). Settings: services/sink-clickhouse/.env.test
// (its guard refuses any database whose name lacks "test").
export default defineConfig({
  test: {
    globals: true,
    include: ['test/**/*.int-spec.ts'],
    setupFiles: ['../../services/sink-clickhouse/test/setup-env.ts'],
    fileParallelism: false,
    testTimeout: 300_000,
    hookTimeout: 180_000,
  },
});
