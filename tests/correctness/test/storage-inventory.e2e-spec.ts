// S4-F9: after the Postgres events sink was retired, Postgres holds metadata, the outbox and the processor's
// checkpoints, nothing else. This test lists the tables of the migrated TEST database (make migrate-test applies every
// migration, 0011 included) and fails on any table outside the allow-list: a new table needs a reason to live in
// Postgres (docs/design/storage-after-stage-4.md), not in ClickHouse.
import { Pool } from 'pg';

/** What Postgres holds after Stage 4, and why (docs/design/storage-after-stage-4.md). */
const ALLOWED: Record<string, string> = {
  tenants: 'S3-F4 tenant registry (admin-api)',
  tenant_config: 'S3-F4 per-tenant config, versioned (admin-api)',
  outbox: 'S3-F4 transactional outbox (admin-api -> outbox-relay -> config.changed)',
  api_keys: 'S4-F8 API key hashes -> tenant (packages/tenant-auth)',
  dlq_meta: 'S3-F5 index of dead letters (sink-clickhouse, tools/dlq-replay)',
  dlq_replays: 'S3-F6 replay book (tools/dlq-replay)',
  processor_checkpoint: 'S4-F5 processor offsets + watermark, fenced',
  processor_state: 'S4-F5 processor window state, same transaction as the checkpoint',
  pgmigrations: 'node-pg-migrate history (tools/pg-migrate)',
  events_stage3_archive: 'Stage 1-3 events, archived by 0011 until make pg-drop-archive',
};

describe('S4-F9 storage inventory (Postgres)', () => {
  const pool = new Pool({ connectionString: process.env.DATABASE_URL, max: 1 });
  afterAll(() => pool.end());

  it('Postgres holds only the allow-listed tables: metadata, outbox, checkpoints (and the archive)', async () => {
    const tables = (await pool.query("select tablename from pg_tables where schemaname = 'public' order by 1")).rows.map((r) => r.tablename as string);
    const unexpected = tables.filter((t) => !(t in ALLOWED));
    expect(unexpected, 'a table outside the allow-list: add it with its reason, or keep it out of Postgres').toEqual([]);
    for (const t of ['tenants', 'tenant_config', 'outbox', 'dlq_meta', 'processor_checkpoint', 'processor_state', 'pgmigrations']) expect(tables).toContain(t);
  });

  it('the events table is gone (archived), and so are the old sink progress and counter tables', async () => {
    const exists = async (t: string) => (await pool.query('select to_regclass($1) is not null as e', [t])).rows[0].e as boolean;
    expect(await exists('events')).toBe(false);
    expect(await exists('sink_offsets')).toBe(false);
    expect(await exists('tenant_counters')).toBe(false);
    expect(await exists('events_stage3_archive')).toBe(true); // until make pg-drop-archive (never on the test database)
  });
});
