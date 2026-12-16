import { defineConfig } from 'vitest/config';

// R11 experiment driver only (experiments/r11.exp-spec.ts, run by loadtests/k6/stage-5/R11/run.sh). Same needs as the
// e2e suite (vitest.config.e2e.ts): Kafka, the migrated TEST database, Redis, the schema registry, built services.
export default defineConfig({
  test: {
    globals: true,
    include: ['experiments/r11.exp-spec.ts'],
    setupFiles: ['../../services/sink-clickhouse/test/setup-env.ts'],
    fileParallelism: false,
    testTimeout: 6 * 3_600_000,
    hookTimeout: 120_000,
  },
});
