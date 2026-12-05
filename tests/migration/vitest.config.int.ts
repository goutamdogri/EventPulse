import { defineConfig } from 'vitest/config';

// Needs the Stage 6 shards and pg-directory with their TEST databases migrated (make shard-bootstrap-test) and
// services/tenant-migrator built (pretest:int). Credentials: POSTGRES_USER / POSTGRES_PASSWORD (infra/compose/.env).
export default defineConfig({
  test: { globals: true, include: ['test/**/*.int-spec.ts'], fileParallelism: false, testTimeout: 180_000, hookTimeout: 60_000 },
});
