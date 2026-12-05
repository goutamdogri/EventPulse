import { defineConfig } from 'vitest/config';

// Needs the dev stack (make infra-up: Kafka, Postgres + PgBouncer, pg-directory, Prometheus with the eventpulse-test
// scrape job), the test databases (make shard-bootstrap-test) and a built ingest-api. make skew-int does all of it.
export default defineConfig({
  test: {
    globals: true,
    include: ['test/**/*.int-spec.ts'],
    fileParallelism: false,
    testTimeout: 180_000,
    hookTimeout: 60_000,
  },
});
