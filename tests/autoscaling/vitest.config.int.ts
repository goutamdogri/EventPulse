import { defineConfig } from 'vitest/config';

// Stage 7 step 6 (S7-F4). Needs the local k3d cluster (make k8s-up), k6 and kubectl (mise pins) on PATH. Long:
// scale-down waits out the 5-minute stabilization window by design. One file at a time (they load the same laptop).
export default defineConfig({
  test: {
    globals: true,
    include: ['test/**/*.int-spec.ts'],
    fileParallelism: false,
    testTimeout: 1_800_000,
    hookTimeout: 300_000,
  },
});
