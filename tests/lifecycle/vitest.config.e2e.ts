import { defineConfig } from 'vitest/config';

// Stage 7 step 1b. Needs the compose stack (make up's containers: Postgres + PgBouncer, Redis, ClickHouse, Kafka, the
// registry with the schemas registered), Toxiproxy (make toxiproxy: the suite creates the proxies if missing), the TEST
// databases migrated (make migrate-all-test, make ch-migrate-test) and the built services (pretest:e2e). Settings come
// from services/sink-clickhouse/.env.test; its guard refuses any database whose name lacks "test".
export default defineConfig({
  test: {
    globals: true,
    include: ['test/**/*.e2e-spec.ts'],
    setupFiles: ['../../services/sink-clickhouse/test/setup-env.ts'],
    fileParallelism: false,
    testTimeout: 300_000,
    hookTimeout: 180_000,
  },
});
