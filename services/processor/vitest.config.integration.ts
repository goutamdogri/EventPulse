import { defineConfig } from 'vitest/config';

// Integration tests against the Postgres TEST database (make migrate-test): the checkpoint store's transactions.
export default defineConfig({
  test: { globals: true, include: ['test/**/*.int-spec.ts'], setupFiles: ['./test/setup-env.ts'], fileParallelism: false, testTimeout: 30_000 },
});
