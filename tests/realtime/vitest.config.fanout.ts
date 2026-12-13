import { defineConfig } from 'vitest/config';

// Stage 9 step 8.4: the fan-out benchmark (test/fanout.bench-spec.ts), not a test suite. Needs make up. make realtime-fanout.
export default defineConfig({
  test: {
    globals: true,
    include: ['test/**/*.bench-spec.ts'],
    testTimeout: 30 * 60_000,
    hookTimeout: 60_000,
  },
});
