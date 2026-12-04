import { defineConfig } from 'vitest/config';

// Integration tests against the running "ep-main" Sentinel group (make infra-up). They FORCE failovers and always
// fail back to the initial primary (container "redis") before they finish, so dev services that use
// REDIS_MODE=standalone on :6379 keep writing to a primary.
export default defineConfig({
  test: { globals: true, include: ['test/**/*.int-spec.ts'], fileParallelism: false, testTimeout: 90_000, hookTimeout: 90_000 },
});
