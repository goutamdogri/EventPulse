import { defineConfig } from 'vitest/config';

// Integration: needs Kafka, the schema registry, Redis and query-api (make infra-up, make kafka-up). The tests start
// their own gateway processes where they need specific settings. make realtime-int-test.
export default defineConfig({
  test: {
    globals: true,
    include: ['test/**/*.int-spec.ts'],
    // Step 0 has no integration suite yet (step 1 adds auth.int-spec.ts). Remove this once one exists.
    passWithNoTests: true,
    fileParallelism: false,
    testTimeout: 120_000,
    hookTimeout: 60_000,
  },
});
