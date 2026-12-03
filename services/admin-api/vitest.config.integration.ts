import { defineConfig } from 'vitest/config';

// Integration tests (S5-F6): the app in process (supertest) against the Postgres TEST database (make migrate-test)
// and the schema registry (config.changed v2 must be registered: make schemas). Outbox rows go to a throw-away topic
// and are deleted afterwards; no relay needed.
export default defineConfig({
  resolve: { tsconfigPaths: true },
  test: { globals: true, include: ['test/**/*.int-spec.ts'], setupFiles: ['./test/setup-env.ts'], fileParallelism: false, testTimeout: 30_000, hookTimeout: 30_000 },
});
