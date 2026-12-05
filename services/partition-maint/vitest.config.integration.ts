import { defineConfig } from 'vitest/config';

// Against the TEST database through PgBouncer (make infra-up, make migrate-shards-test for the ep_* helpers), on
// throw-away tables. Credentials: infra/compose/.env (loaded by the test:integration script).
export default defineConfig({
  test: { globals: true, include: ['test/**/*.int-spec.ts'], fileParallelism: false, testTimeout: 60_000, hookTimeout: 60_000 },
});
