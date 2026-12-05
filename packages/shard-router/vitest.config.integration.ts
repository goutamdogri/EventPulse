import { defineConfig } from 'vitest/config';

// Integration tests against pg-directory (directory_test through PgBouncer :6432) and the test shards.
export default defineConfig({
  test: { globals: true, include: ['test/**/*.int-spec.ts'], fileParallelism: false, testTimeout: 60_000, hookTimeout: 60_000 },
});
