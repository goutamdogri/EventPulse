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
// S5-F9: endpoints here point at 127.0.0.1 (nothing listens; the notifier is not running). Dev allow list for
// loopback only; [::1], private ranges and metadata stay blocked (tested below), and a fake DNS answer for one host.
process.env.WEBHOOK_ALLOWED_PORTS = 'any';
process.env.WEBHOOK_ALLOW_CIDRS = '127.0.0.0/8';
process.env.WEBHOOK_FAKE_DNS = JSON.stringify({ 'private.example.test': ['192.168.1.10'], 'mixed.example.test': ['93.184.216.34', '10.1.2.3'], 'public.example.test': ['93.184.216.34'] });
process.env.WEBHOOK_SECRET_OVERLAP_S = '3600';
