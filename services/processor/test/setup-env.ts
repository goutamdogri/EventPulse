import { resolve } from 'node:path';
import { loadEnvFile } from 'node:process';

// The Postgres test database of services/sink-clickhouse/.env.test (the Stage 4 suites share it). Never a dev database.
loadEnvFile(resolve(import.meta.dirname, '../../sink-clickhouse/.env.test'));
const db = new URL(process.env.DATABASE_URL ?? 'postgres://x/none').pathname.slice(1);
if (!/test/i.test(db)) throw new Error(`refusing to run against Postgres database "${db}": its name must contain "test"`);
