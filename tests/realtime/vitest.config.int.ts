import { defineConfig } from 'vitest/config';

// Integration: needs the running stack (make up: Kafka, the schema registry, Redis, Postgres, admin-api, outbox-relay,
// query-api, and the gateway on :8120 with its default limits). make realtime-int-test.
export default defineConfig({
  test: {
    globals: true,
    include: ['test/**/*.int-spec.ts'],
    fileParallelism: false,
    testTimeout: 120_000,
    hookTimeout: 60_000,
  },
});
