import { defineConfig } from 'vitest/config';

// Needs the Stage 6 Postgres instances up (make infra-up) and every shard's TEST database migrated
// (make migrate-shards-test). Credentials: POSTGRES_USER / POSTGRES_PASSWORD from infra/compose/.env (loaded by the
// test:int script) or SHARD_URLS_TEST.
export default defineConfig({
  test: {
    globals: true,
    include: ['test/**/*.int-spec.ts'],
    fileParallelism: false,
    testTimeout: 60_000,
    hookTimeout: 60_000,
  },
});
