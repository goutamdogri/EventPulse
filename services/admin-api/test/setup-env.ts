import { randomBytes } from 'node:crypto';
import { resolve } from 'node:path';
import { loadEnvFile } from 'node:process';

// The Postgres test database of services/sink-clickhouse/.env.test (shared by the integration suites). Never a dev database.
loadEnvFile(resolve(import.meta.dirname, '../../sink-clickhouse/.env.test'));
const db = new URL(process.env.DATABASE_URL ?? 'postgres://x/none').pathname.slice(1);
if (!/test/i.test(db)) throw new Error(`refusing to run against Postgres database "${db}": its name must contain "test"`);

process.env.ADMIN_API_KEY = 'int-test-admin-key-0123456789';
process.env.CONFIG_TOPIC = `config.changed.int-${process.pid}`;
process.env.OUTBOX_NOTIFY = 'false';
process.env.DEBUG_FAULTS = 'true';
process.env.WEBHOOK_SECRET_KEY = randomBytes(32).toString('base64');
process.env.WEBHOOK_ALLOW_HTTP = 'true';
