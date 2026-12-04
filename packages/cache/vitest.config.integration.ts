import { defineConfig } from 'vitest/config';

// Integration tests against the real redis-cache (:6390) and its Toxiproxy proxy (:16390, `make toxiproxy`).
export default defineConfig({
  test: { globals: true, include: ['test/**/*.int-spec.ts'], fileParallelism: false, testTimeout: 30_000, hookTimeout: 30_000 },
});
