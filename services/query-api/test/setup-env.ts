import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { parseEnv } from 'node:util';

// query-api reads as query_api (services/query-api/.env.test); the tests SEED as the writer (sink-clickhouse's
// .env.test). Both must point at the test databases.
const own = parseEnv(readFileSync(resolve(import.meta.dirname, '../.env.test'), 'utf8')) as Record<string, string>;
const writer = parseEnv(readFileSync(resolve(import.meta.dirname, '../../sink-clickhouse/.env.test'), 'utf8')) as Record<string, string>;
for (const [k, v] of Object.entries(own)) process.env[k] ??= v;
process.env.WRITER_CLICKHOUSE_USER = writer.CLICKHOUSE_USER;
process.env.WRITER_CLICKHOUSE_PASSWORD = writer.CLICKHOUSE_PASSWORD;
const db = new URL(process.env.DATABASE_URL ?? 'postgres://x/none').pathname.slice(1);
if (!/test/i.test(db) || !/test/i.test(process.env.CLICKHOUSE_DB ?? '')) throw new Error(`refusing to run against "${db}" / "${process.env.CLICKHOUSE_DB}": both names must contain "test"`);

// Stage 6 (S6-F5): the key cache's L2 on the cache ring, test database 15.
process.env.REDIS_RING_DB ??= '15';
