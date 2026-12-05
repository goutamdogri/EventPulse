import { defineConfig } from 'vitest/config';

// Integration tests against the real ring nodes (redis-rl-1..4 :6401-6404, redis-cache-1..3 :6411-6413), database 15.
export default defineConfig({
  test: { globals: true, include: ['test/**/*.int-spec.ts'], fileParallelism: false, testTimeout: 120_000, hookTimeout: 30_000 },
});
