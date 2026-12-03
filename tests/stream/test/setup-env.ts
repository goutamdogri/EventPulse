// The stream suite needs ClickHouse: its settings come from sink-clickhouse's .env.test (variables already set win),
// and only a ClickHouse database whose name contains "test" is accepted.
import { config } from 'dotenv';
import { resolve } from 'node:path';

config({ path: resolve(import.meta.dirname, '../../../services/sink-clickhouse/.env.test'), quiet: true });
if (!process.env.CLICKHOUSE_PASSWORD) throw new Error('CLICKHOUSE_PASSWORD is required: copy services/sink-clickhouse/.env.test.example to .env.test');
if (!/test/i.test(process.env.CLICKHOUSE_DB ?? '')) {
  throw new Error(`Refusing to run against ClickHouse database "${process.env.CLICKHOUSE_DB ?? ''}": its name must contain "test"`);
}
