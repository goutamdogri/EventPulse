// Stage 6 (step 6a part 1, S6-F6): the migration state store (directory_test) and the change capture (test shards).
//
//   - plan: PLANNED with the source = the current placement; one active migration per tenant
//   - every transition = state + history row (timestamp, operator, lease token) in one transaction
//   - the lease token fences: a worker whose lease was taken over cannot transition, save progress or heartbeat
//   - operator abort takes the migration over; illegal edges refused
//   - capture: a captured tenant's every insert / update / delete lands in migration_changelog in the same
//     transaction (a rollback leaves nothing), with the parent table name for partitioned tables; other tenants
//     write nothing; the registry and the shards agree; the trigger's overhead is measured
import { randomUUID } from 'node:crypto';
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import pg from 'pg';
import { DirectoryConflictError, IllegalTransitionError, LeaseLostError, MigrationStore, NOT_MIGRATED, TENANT_TABLES, openDirectory } from '@eventpulse/shard-router';
import type { DirectoryStore } from '@eventpulse/shard-router';

const user = process.env.POSTGRES_USER;
const pass = process.env.POSTGRES_PASSWORD;
if (!user || !pass) throw new Error('POSTGRES_USER / POSTGRES_PASSWORD (infra/compose/.env)');
const cred = `${encodeURIComponent(user)}:${encodeURIComponent(pass)}`;
const DIRECTORY = `postgres://${cred}@localhost:6432/directory_test`;
const SHARD2 = `postgres://${cred}@localhost:6432/shard2_test`;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

let dir: DirectoryStore;
let store: MigrationStore;
let shard: pg.Pool;
const tenants: string[] = [];

/** A tenant placed on s2 (directly in the directory: test data) with its row on s2. */
async function tenantOnS2(prefix = 'mig'): Promise<string> {
  const t = `${prefix}_${randomUUID().slice(0, 8)}`;
  await dir.q("INSERT INTO tenant_placement (tenant_id, shard_id, epoch, status) VALUES ($1, 's2', (SELECT epoch FROM shard_map_epoch), 'active')", [t]);
  await shard.query('INSERT INTO tenants (tenant_id, name) VALUES ($1, $1)', [t]);
  tenants.push(t);
  return t;
}

beforeAll(async () => {
  dir = openDirectory({ url: DIRECTORY, name: 'it-migration', max: 4 });
  store = new MigrationStore(dir);
  shard = new pg.Pool({ connectionString: SHARD2, max: 3 });
});

afterAll(async () => {
  await dir.q("UPDATE tenant_migrations SET state = 'ABORTED' WHERE tenant_id = ANY($1) AND state NOT IN ('DONE', 'ABORTED')", [tenants]);
  await dir.q('DELETE FROM tenant_placement WHERE tenant_id = ANY($1)', [tenants]);
  for (const t of ['action_log', 'actions', 'alert_transitions', 'alerts', 'rules', 'api_keys', 'tenant_limits', 'tenant_config', 'tenants']) await shard.query(`DELETE FROM ${t} WHERE tenant_id = ANY($1)`, [tenants]);
  await shard.query('DELETE FROM migration_capture WHERE tenant_id = ANY($1)', [tenants]);
  await shard.query('DELETE FROM migration_changelog WHERE tenant_id = ANY($1)', [tenants]);
  await shard.end();
  await dir.o.pool.end();
});

describe('migration store', () => {
  it('plan: PLANNED from the current placement; one active migration per tenant; bad targets refused', async () => {
    const t = await tenantOnS2();
    const m = await store.plan({ tenantId: t, targetShard: 's3', createdBy: 'it-op' });
    expect(m).toMatchObject({ tenantId: t, sourceShard: 's2', targetShard: 's3', state: 'PLANNED', leaseToken: 0 });
    await expect(store.plan({ tenantId: t, targetShard: 's1', createdBy: 'it-op' })).rejects.toBeInstanceOf(DirectoryConflictError);
    const u = await tenantOnS2();
    await expect(store.plan({ tenantId: u, targetShard: 's2', createdBy: 'it-op' })).rejects.toThrow(/already on s2/);
    await expect(store.plan({ tenantId: u, targetShard: 's77', createdBy: 'it-op' })).rejects.toThrow(/s77/);
    expect((await store.transitions(m.migrationId)).map((x) => [x.fromState, x.toState, x.operator])).toEqual([[null, 'PLANNED', 'it-op']]);
  });

  it('transitions: guarded by the lease token, each with its history row; illegal edges refused', async () => {
    const t = await tenantOnS2();
    const m = await store.plan({ tenantId: t, targetShard: 's3', createdBy: 'it-op' });
    const c = (await store.claim('worker-a', 30_000, m.migrationId))!;
    expect(c.leaseToken).toBe(1);
    await store.transition(m.migrationId, c.leaseToken, 'COPYING', 'worker-a', { progress: { hw: 5 }, detail: { capture: true } });
    await store.saveProgress(m.migrationId, c.leaseToken, { tables: { tenants: { cursor: ['x'] } } });
    await expect(store.transition(m.migrationId, c.leaseToken, 'CUTOVER', 'worker-a')).rejects.toBeInstanceOf(IllegalTransitionError);
    const after = await store.transition(m.migrationId, c.leaseToken, 'DUAL_WRITE', 'worker-a');
    expect(after.progress).toMatchObject({ hw: 5, tables: { tenants: { cursor: ['x'] } } });
    const h = await store.transitions(m.migrationId);
    expect(h.map((x) => [x.seq, x.fromState, x.toState, x.operator, x.leaseToken])).toEqual([
      [1, null, 'PLANNED', 'it-op', 0],
      [2, 'PLANNED', 'COPYING', 'worker-a', 1],
      [3, 'COPYING', 'DUAL_WRITE', 'worker-a', 1],
    ]);
    expect(h.every((x) => x.at instanceof Date)).toBe(true);
    expect(h[1].detail).toEqual({ capture: true });
  });

  it('lease takeover: the paused worker\'s token is dead (transition, progress, heartbeat all refused)', async () => {
    const t = await tenantOnS2();
    const m = await store.plan({ tenantId: t, targetShard: 's1', createdBy: 'it-op' });
    const a = (await store.claim('worker-a', 300, m.migrationId))!;
    expect(await store.claim('worker-b', 30_000, m.migrationId)).toBeNull(); // still leased
    await sleep(500); // worker-a "paused" past its lease
    const b = (await store.claim('worker-b', 30_000, m.migrationId))!;
    expect(b.leaseToken).toBe(a.leaseToken + 1);
    await expect(store.transition(m.migrationId, a.leaseToken, 'COPYING', 'worker-a')).rejects.toBeInstanceOf(LeaseLostError);
    await expect(store.saveProgress(m.migrationId, a.leaseToken, { x: 1 })).rejects.toBeInstanceOf(LeaseLostError);
    await expect(store.heartbeat(m.migrationId, a.leaseToken, 30_000)).rejects.toBeInstanceOf(LeaseLostError);
    await store.transition(m.migrationId, b.leaseToken, 'COPYING', 'worker-b');
    expect((await store.transitions(m.migrationId)).filter((x) => x.toState === 'COPYING')).toHaveLength(1); // no double transition
  });

  it('two workers racing to claim: exactly one gets it', async () => {
    const t = await tenantOnS2();
    const m = await store.plan({ tenantId: t, targetShard: 's3', createdBy: 'it-op' });
    const got = await Promise.all(Array.from({ length: 6 }, (_, i) => store.claim(`w${i}`, 30_000, m.migrationId)));
    expect(got.filter((x) => x !== null)).toHaveLength(1);
  });

  it('operator abort fences the worker and leaves ABORTING; resume clears the error and the lease', async () => {
    const t = await tenantOnS2();
    const m = await store.plan({ tenantId: t, targetShard: 's3', createdBy: 'it-op' });
    const w = (await store.claim('worker-a', 30_000, m.migrationId))!;
    await store.transition(m.migrationId, w.leaseToken, 'COPYING', 'worker-a');
    const ab = await store.abort(m.migrationId, 'it-op', 'operator said so');
    expect(ab).toMatchObject({ state: 'ABORTING', error: 'operator said so', leaseOwner: null });
    await expect(store.saveProgress(m.migrationId, w.leaseToken, { x: 1 })).rejects.toBeInstanceOf(LeaseLostError);
    const r = await store.resume(m.migrationId, 'it-op');
    expect(r).toMatchObject({ state: 'ABORTING', error: null, leaseOwner: null });
    const w2 = (await store.claim('worker-b', 30_000, m.migrationId))!;
    expect((await store.transition(m.migrationId, w2.leaseToken, 'ABORTED', 'worker-b')).leaseOwner).toBeNull();
    await expect(store.abort(m.migrationId, 'it-op', 'again')).rejects.toBeInstanceOf(IllegalTransitionError);
    // a finished migration frees the tenant for a new one
    expect((await store.plan({ tenantId: t, targetShard: 's1', createdBy: 'it-op' })).state).toBe('PLANNED');
  });
});

describe('change capture on a shard', () => {
  it('a captured tenant\'s writes land in the changelog in the same transaction; other tenants write nothing', async () => {
    const t = await tenantOnS2('cap');
    const other = await tenantOnS2('cap');
    await shard.query("INSERT INTO migration_capture (tenant_id, migration_id) VALUES ($1, 'm_test')", [t]);
    const before = Number((await shard.query('SELECT coalesce(max(seq), 0) AS s FROM migration_changelog')).rows[0].s);
    for (const x of [t, other]) {
      await shard.query("INSERT INTO tenant_limits (tenant_id, rate_per_s, burst, max_payload_bytes, max_inflight, action_rate_per_min, action_concurrency, max_rules) VALUES ($1, 1, 1, 1024, 1, 1, 1, 1)", [x]);
      await shard.query('UPDATE tenant_limits SET burst = 2 WHERE tenant_id = $1', [x]);
      await shard.query("INSERT INTO alert_transitions (rule_id, alert_id, seq, transition, tenant_id, window_start, window_end, value, threshold) VALUES ('r_cap', 'a1', 1, 'PENDING', $1, now(), now() + interval '1 minute', 1, 1)", [x]);
      await shard.query('DELETE FROM tenant_limits WHERE tenant_id = $1', [x]);
    }
    // rolled back: no changelog row either
    const c = await shard.connect();
    try {
      await c.query('BEGIN');
      await c.query("INSERT INTO api_keys (key_hash, tenant_id) VALUES (repeat('a', 64), $1)", [t]);
      await c.query('ROLLBACK');
    } finally {
      c.release();
    }
    const log = (await shard.query('SELECT tenant_id, tbl, pk, op FROM migration_changelog WHERE seq > $1 ORDER BY seq', [before])).rows;
    expect(log.every((r) => r.tenant_id === t)).toBe(true);
    expect(log.map((r) => [r.tbl, r.op])).toEqual([
      ['tenant_limits', 'I'],
      ['tenant_limits', 'U'],
      ['alert_transitions', 'I'], // the parent's name, not the partition's
      ['tenant_limits', 'D'],
    ]);
    expect(log[0].pk).toEqual({ tenant_id: t });
    expect(Object.keys(log[2].pk).sort()).toEqual(['alert_id', 'rule_id', 'seq', 'window_start']);
    await shard.query('DELETE FROM alert_transitions WHERE tenant_id = ANY($1)', [[t, other]]);
  });

  it('the registry and the shard agree: same primary keys, the capture and fence triggers on each, every tenant_id table classified', async () => {
    const pks = (await shard.query(`SELECT c.relname AS t, array_agg(a.attname::text ORDER BY array_position(k.conkey, a.attnum)) AS cols
        FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(k.conkey)
       WHERE k.contype = 'p' AND NOT c.relispartition AND c.relnamespace = 'public'::regnamespace GROUP BY c.relname`)).rows;
    const pkOf = new Map(pks.map((r) => [r.t, r.cols]));
    for (const t of TENANT_TABLES) expect({ table: t.table, pk: pkOf.get(t.table) }).toEqual({ table: t.table, pk: [...t.pk] });
    const triggers = new Set((await shard.query("SELECT DISTINCT c.relname AS t FROM pg_trigger g JOIN pg_class c ON c.oid = g.tgrelid WHERE g.tgname = 'ep_capture' AND NOT c.relispartition")).rows.map((r) => r.t));
    expect([...triggers].sort()).toEqual(TENANT_TABLES.map((t) => t.table).sort());
    // step 6b: the fence trigger on every tenant table too (0006)
    const fences = new Set((await shard.query("SELECT DISTINCT c.relname AS t FROM pg_trigger g JOIN pg_class c ON c.oid = g.tgrelid WHERE g.tgname = 'ep_fence' AND NOT c.relispartition")).rows.map((r) => r.t));
    expect([...fences].sort()).toEqual(TENANT_TABLES.map((t) => t.table).sort());
    const withTenant = (await shard.query("SELECT DISTINCT c.relname AS t FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid WHERE a.attname = 'tenant_id' AND c.relkind IN ('r', 'p') AND NOT c.relispartition AND c.relnamespace = 'public'::regnamespace")).rows.map((r) => r.t as string);
    const classified = new Set([...TENANT_TABLES.map((t) => t.table), ...Object.keys(NOT_MIGRATED)]);
    expect(withTenant.filter((t) => !classified.has(t) && !t.endsWith('_legacy'))).toEqual([]);
  });

  it('trigger overhead: not captured (the fast path) vs captured vs no trigger at all (measured, recorded)', async () => {
    const t = await tenantOnS2('ovh');
    const run = async (label: string, captured: boolean, noTrigger: boolean) => {
      if (captured) await shard.query("INSERT INTO migration_capture (tenant_id, migration_id) VALUES ($1, 'm_test') ON CONFLICT DO NOTHING", [t]);
      else await shard.query('DELETE FROM migration_capture WHERE tenant_id = $1', [t]);
      const c = await shard.connect();
      try {
        await c.query('BEGIN');
        if (noTrigger) await c.query('SET LOCAL session_replication_role = replica'); // triggers off in this transaction
        const n = 2_000;
        const t0 = performance.now();
        await c.query(`INSERT INTO alert_transitions (rule_id, alert_id, seq, transition, tenant_id, window_start, window_end, value, threshold)
                       SELECT 'r_ovh_' || $2::text, 'a', g, 'PENDING', $1, now(), now() + interval '1 minute', 1, 1 FROM generate_series(1, $3::int) g`, [t, label, n]);
        const ms = performance.now() - t0;
        await c.query('ROLLBACK');
        return { label, rows: n, ms: Math.round(ms * 10) / 10, us_per_row: Math.round((ms * 1000) / n) };
      } finally {
        c.release();
      }
    };
    const samples: { label: string; rows: number; ms: number; us_per_row: number }[] = [];
    for (let i = 0; i < 3; i++) samples.push(await run('no_trigger', false, true), await run('not_captured', false, false), await run('captured', true, false));
    await shard.query('DELETE FROM migration_capture WHERE tenant_id = $1', [t]);
    const best = (l: string) => samples.filter((s) => s.label === l).sort((a, b) => a.ms - b.ms)[0];
    const out = resolve(import.meta.dirname, '../../../docs/generated/migration-capture.json');
    mkdirSync(dirname(out), { recursive: true });
    writeFileSync(out, `${JSON.stringify({ measured_at: new Date().toISOString(), what: '2000-row INSERT into alert_transitions (partitioned) in one statement, best of 3, rolled back', no_trigger: best('no_trigger'), not_captured: best('not_captured'), captured: best('captured'), caveat: 'one machine, PgBouncer in between; relative, not capacity' }, null, 2)}\n`);
    expect(best('captured').ms).toBeGreaterThan(0);
  });
});
