import { Registry } from '@prometheus-io/client';
import { HEARTBEAT_UPDATE_SQL, HeartbeatWriter, LagMetrics, ReplicaLagProbe } from './lag.js';

const poolOf = (impl: (sql: string, params?: unknown[]) => Promise<unknown>) => ({ query: impl }) as never;

describe('HeartbeatWriter', () => {
  it('updates the one row with the writer name and counts ok / error', async () => {
    const reg = new Registry();
    const m = new LagMetrics(reg);
    const calls: unknown[][] = [];
    const w = new HeartbeatWriter(poolOf(async (sql, p) => { calls.push([sql, p]); return { rowCount: 1 }; }), 'admin-api', 1000, m);
    await w.once();
    expect(calls).toEqual([[HEARTBEAT_UPDATE_SQL, ['admin-api']]]);
    expect(w.lastOkAt).not.toBeNull();
    const bad = new HeartbeatWriter(poolOf(async () => { throw new Error('down'); }), 'admin-api', 1000, m);
    await bad.once();
    expect(bad.lastError).toBe('down');
    const text = await reg.metrics();
    expect(text).toMatch(/ep_pg_heartbeat_writes_total\{service="admin-api",result="ok"\} 1/);
    expect(text).toMatch(/ep_pg_heartbeat_writes_total\{service="admin-api",result="error"\} 1/);
  });
});

describe('ReplicaLagProbe', () => {
  it('reads staleness from a node in recovery', async () => {
    const reg = new Registry();
    const p = new ReplicaLagProbe(poolOf(async () => ({ rowCount: 1, rows: [{ age: 1.25, in_recovery: true }] })), 'admin-api', 1000, new LagMetrics(reg));
    await p.once();
    expect(p.current).toMatchObject({ lagS: 1.25, ok: true, error: null });
    expect(await reg.metrics()).toMatch(/ep_pg_replica_observed_lag_seconds\{service="admin-api"\} 1.25/);
  });

  it('a primary behind the replica URL, a missing row and a failed query are not ok (and keep the last lag)', async () => {
    let next: () => Promise<unknown> = async () => ({ rowCount: 1, rows: [{ age: 0.5, in_recovery: true }] });
    const reg = new Registry();
    const p = new ReplicaLagProbe(poolOf(() => next()), 's', 1000, new LagMetrics(reg));
    await p.once();
    next = async () => ({ rowCount: 1, rows: [{ age: 0.1, in_recovery: false }] });
    await p.once();
    expect(p.current).toMatchObject({ ok: false, lagS: 0.5, error: 'the replica URL reaches a primary' });
    next = async () => ({ rowCount: 0, rows: [] });
    await p.once();
    expect(p.current.ok).toBe(false);
    next = async () => { throw new Error('timeout'); };
    await p.once();
    expect(p.current).toMatchObject({ ok: false, error: 'timeout' });
    const t = await reg.metrics();
    for (const reason of ['not_replica', 'no_heartbeat', 'error']) expect(t).toMatch(new RegExp(`ep_pg_replica_probe_errors_total\\{service="s",reason="${reason}"\\} 1`));
    expect(t).toMatch(/ep_pg_replica_probe_up\{service="s"\} 0/);
  });

  it('negative ages (clock rounding) clamp to 0; a stale reading is not fresh', async () => {
    const p = new ReplicaLagProbe(poolOf(async () => ({ rowCount: 1, rows: [{ age: -0.002, in_recovery: true }] })), 's', 1000);
    await p.once();
    expect(p.current.lagS).toBe(0);
    expect(p.fresh(5_000).ok).toBe(true);
    expect(p.fresh(5_000, Date.now() + 10_000)).toMatchObject({ ok: false, error: 'probe reading stale' });
  });
});
