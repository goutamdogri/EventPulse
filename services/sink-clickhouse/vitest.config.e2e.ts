import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    globals: true,
    root: './',
    include: ['test/**/*.e2e-spec.ts'],
    setupFiles: ['./test/setup-env.ts'],
    fileParallelism: false, // the e2e files share Kafka, ClickHouse and Toxiproxy
    testTimeout: 240_000,
    hookTimeout: 120_000,
  },
});
