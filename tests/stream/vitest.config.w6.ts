import { defineConfig } from 'vitest/config';

// W6 (Stage 4 experiment "tiny inserts and too many parts"): the measurement harness bench/w6.bench.ts, started by
// loadtests/k6/stage-4/W6/run.sh. Same infrastructure and settings as the e2e suite (vitest.config.e2e.ts); one
// "test" per run, so a failed run is recorded and the next one still starts.
export default defineConfig({
  test: {
    globals: true,
    include: ['bench/w6.bench.ts'],
    setupFiles: ['./test/setup-env.ts'],
    fileParallelism: false,
    testTimeout: 1_200_000,
    hookTimeout: 120_000,
  },
});
