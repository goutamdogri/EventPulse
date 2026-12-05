import 'reflect-metadata';
import { FaultInjector, loadFaultConfig } from '@eventpulse/fault-injector';
import { AdminMetrics } from '../observability/metrics.js';
import { TenantWriteService } from './tenant-write.service.js';

// The order of the shared write path with a fake client: lock -> entity write -> bump -> snapshot -> enqueue -> commit,
// and ROLLBACK (no COMMIT) whenever anything throws.
function fake(opts: { tenant?: boolean } = {}) {
  const log: string[] = [];
  let version = 4;
  const client = {
    released: undefined as boolean | undefined, // release(destroy): false = back to the pool
    async query(sql: string) {
      const s = sql.trim();
      log.push(s.split(/\s+/).slice(0, 3).join(' '));
      if (s.startsWith('SELECT config_version FROM tenants')) return { rowCount: opts.tenant === false ? 0 : 1, rows: opts.tenant === false ? [] : [{ config_version: version }] };
      if (s.startsWith('UPDATE tenants SET config_version')) return { rowCount: 1, rows: [{ config_version: ++version, changed_at: new Date() }] };
      if (s.includes('FROM tenants t')) return { rowCount: 1, rows: [{ tenant_id: 'a', config_version: version, config: {}, endpoint_ids: [] }] };
      if (s.startsWith('SELECT txid_current_if_assigned')) return { rows: [{ xid: '1' }] };
      if (s.startsWith('INSERT INTO outbox')) return { rows: [{ id: String(100 + version) }] };
      return { rowCount: 1, rows: [] };
    },
    release(destroy?: boolean) {
      this.released = destroy ?? false;
    },
  };
  const pool = { connect: async () => client };
  // S6-F5: the service reaches the tenant's shard through the TenantDb
  const db = { poolFor: async () => pool, retryFenced: (_t: string, fn: (p: unknown, s: string) => Promise<unknown>) => fn(pool, 's1') };
  const cfg = { configTopic: 'config.changed', outboxNotify: false } as never;
  const serde = { serde: { ready: true, encode: () => Buffer.from('x') } } as never;
  return { log, client, pool, db, cfg, serde };
}

const make = (f: ReturnType<typeof fake>, faults = new FaultInjector()) => new TenantWriteService(f.db as never, f.cfg, faults, f.serde, new AdminMetrics());

describe('TenantWriteService', () => {
  it('lock, write, then per event: bump, snapshot, enqueue; COMMIT last; versions increase per event', async () => {
    const f = fake();
    const { result, events } = await make(f).run('a', async ({ tx, emit }) => {
      await tx.query('UPDATE rules SET x');
      await emit({ kind: 'rule', entityId: 'r_1' });
      await emit({ kind: 'endpoint', entityId: 'e_1', deleted: true });
      return 'done';
    });
    expect(result).toBe('done');
    expect(events.map((e) => [e.kind, e.version])).toEqual([
      ['rule', 5],
      ['endpoint', 6],
    ]);
    expect(f.log.filter((l) => !l.startsWith('SELECT txid'))).toEqual([
      'BEGIN',
      'SELECT config_version FROM',
      'UPDATE rules SET',
      'UPDATE tenants SET',
      'SELECT t.tenant_id, t.config_version,',
      'INSERT INTO outbox',
      'UPDATE tenants SET',
      'SELECT t.tenant_id, t.config_version,',
      'INSERT INTO outbox',
      'COMMIT',
    ]);
    expect(f.client.released).toBe(false); // released, not destroyed
  });

  it('unknown tenant: 404 before fn runs, rolled back', async () => {
    const f = fake({ tenant: false });
    let ran = false;
    await expect(make(f).run('nope', async () => (ran = true))).rejects.toMatchObject({ status: 404 });
    expect(ran).toBe(false);
    expect(f.log.at(-1)).toBe('ROLLBACK');
  });

  it('an error in fn or at the fault point rolls back: no COMMIT', async () => {
    const f = fake();
    await expect(make(f).run('a', async () => Promise.reject(new Error('boom')))).rejects.toThrow('boom');
    expect(f.log).not.toContain('COMMIT');
    expect(f.log.at(-1)).toBe('ROLLBACK');

    const g = fake();
    const faults = new FaultInjector(loadFaultConfig({ DEBUG_FAULTS: 'true', FAULT_ERRORS: 'admin:after-update-before-commit=XX000' }));
    await expect(make(g, faults).run('a', async ({ emit }) => emit({ kind: 'limits' }))).rejects.toMatchObject({ code: 'XX000' });
    expect(g.log).toContain('INSERT INTO outbox');
    expect(g.log).not.toContain('COMMIT');
    expect(g.log.at(-1)).toBe('ROLLBACK');
  });

  it('503 when the schema id is not known yet, before touching Postgres', async () => {
    const f = fake();
    const svc = new TenantWriteService(f.db as never, f.cfg, new FaultInjector(), { serde: { ready: false } } as never, new AdminMetrics());
    await expect(svc.run('a', async () => 1)).rejects.toMatchObject({ status: 503 });
    expect(f.log).toEqual([]);
  });
});
