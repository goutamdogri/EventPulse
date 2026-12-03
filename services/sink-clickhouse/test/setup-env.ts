import { config } from 'dotenv';
import { resolve } from 'node:path';

// e2e tests need Kafka, Postgres (a SEPARATE test database with migrations: make migrate-test), ClickHouse with the
// test database migrated (make ch-migrate-test) and Toxiproxy (make toxiproxy, proxy "ch" on :18123).
config({ path: resolve(import.meta.dirname, '../.env.test'), quiet: true });

for (const k of ['DATABASE_URL', 'CLICKHOUSE_PASSWORD']) {
  if (!process.env[k]) throw new Error(`${k} is required for e2e tests: copy .env.test.example to .env.test and set it`);
}
// Guard: never against the dev databases.
const pgDb = new URL(process.env.DATABASE_URL!).pathname.replace(/^\//, '');
const chDb = process.env.CLICKHOUSE_DB ?? '';
if (!/test/i.test(pgDb) || !/test/i.test(chDb)) {
  throw new Error(`Refusing to run e2e tests against Postgres "${pgDb}" / ClickHouse "${chDb}": both database names must contain "test"`);
}
process.env.LOG_ENABLED ??= 'false';
process.env.KAFKA_LOG_LEVEL ??= 'error';
