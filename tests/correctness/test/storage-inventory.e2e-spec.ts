// S4-F9: after the Postgres events sink was retired, Postgres holds metadata, the outbox and the processor's
// checkpoints, nothing else. This test lists the tables of the migrated TEST database (make migrate-test applies every
// migration, 0011 included) and fails on any table outside the allow-list: a new table needs a reason to live in
// Postgres (docs/design/storage-after-stage-4.md), not in ClickHouse.
import { Pool } from 'pg';

/** What Postgres holds after Stage 4 (and Stage 5's control-plane tables), and why (docs/design/storage-after-stage-4.md). */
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
  // Stage 5: configuration and control-plane state, written transactionally with the outbox; no event data.
  tenant_limits: 'S5-F1 per-tenant limits (admin-api, read through the config cache)',
  rules: 'S5-F6 alert rule definitions (admin-api)',
  webhook_endpoints: 'S5-F6 webhook endpoints with encrypted signing secrets (admin-api)',
  alerts: 'S5-F7 current alert state per rule (rule engine; Redis mirror is ephemeral)',
  alert_transitions: 'S5-F7 FIRING / RESOLVED history, unique per transition (rule engine, same tx as its action)',
  rule_engine_offsets: 'S5-F7 aggregates.out offsets stored with the rule engine writes',
  actions: 'S5-F8 one row per action, written with its transition and outbox row (rule engine)',
  action_log: 'S5-F8 delivery dedup and state per idempotency key (notifier)',
  endpoint_breaker_state: 'S5-F8 per-instance endpoint breaker mirror (notifier, admin health)',
  webhook_security_audit: 'S5-F9 blocked webhook destinations (admin-api, notifier)',
  // Stage 6: the core database is also tenant shard s1, so it carries the shard migration set's history too.
  shard_pgmigrations: 'S6 step 0: node-pg-migrate history of db/shard-migrations (tools/pg-migrate, every shard)',
  replication_heartbeat: 'S6-F2: one row rewritten every second on the primary; replica staleness = now() - ts (packages/pg)',
  migration_capture: 'S6-F6: tenants whose changes are being captured during a migration (shard migrations, every shard)',
  migration_changelog: 'S6-F6: keys changed during a migration, replayed by the catch-up then deleted (every shard)',
  tenant_fence: 'S6-F6: freezing / moved fences of migrated tenants (EP001 / EP002 triggers, every shard)',
};

describe('S4-F9 storage inventory (Postgres)', () => {
  const pool = new Pool({ connectionString: process.env.DATABASE_URL, max: 1 });
  afterAll(() => pool.end());

  it('Postgres holds only the allow-listed tables: metadata, outbox, checkpoints (and the archive)', async () => {
    // S6-F1: a partition (outbox_p20261204, dlq_meta_default, ...) is part of its parent, which is what is allow-listed
    const tables = (await pool.query(
      "select t.tablename from pg_tables t join pg_class c on c.oid = to_regclass('public.' || quote_ident(t.tablename)) where t.schemaname = 'public' and not c.relispartition order by 1",
    )).rows.map((r) => r.tablename as string);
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
