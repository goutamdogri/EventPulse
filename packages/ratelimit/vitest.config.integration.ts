import { defineConfig } from 'vitest/config';

// Integration tests against the real main Redis ("ep-main" primary on :6379), database 15 (TEST_REDIS_URL): the Lua
// scripts, Lua vs in-memory oracle, concurrency against one bucket, key expiry, the fixed-window boundary.
export default defineConfig({
  test: { globals: true, include: ['test/**/*.int-spec.ts'], fileParallelism: false, testTimeout: 120_000, hookTimeout: 30_000 },
});
