import { defineConfig } from 'vitest/config';

// W12 (Stage 4 experiment "backfill and reprocessing"): the measurement harness bench/w12.bench.ts, started by
// loadtests/k6/stage-4/W12/run.sh. Same infrastructure and settings as the e2e suite (vitest.config.e2e.ts); one
// "test" per run, so a failed run is recorded and the next one still starts.
export default defineConfig({
  test: {
    globals: true,
    include: ['bench/w12.bench.ts'],
    setupFiles: ['./test/setup-env.ts'],
    fileParallelism: false,
    testTimeout: 1_200_000,
    hookTimeout: 120_000,
  },
});
