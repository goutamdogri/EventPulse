import { defineConfig } from 'vitest/config';

// End to end: needs the whole pipeline running (make up), including the gateway(s). GW_URL (default
// http://localhost:8120), QUERY_API_URL (default http://localhost:8050). make realtime-e2e.
export default defineConfig({
  test: {
    globals: true,
    include: ['test/**/*.e2e-spec.ts'],
    fileParallelism: false,
    testTimeout: 180_000,
    hookTimeout: 60_000,
  },
});
