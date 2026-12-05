// Step 9 (S6-F9): the rebalancer's tick against an in-memory plan store and a fake Prometheus.
import type { Migration, RebalancePlan } from '@eventpulse/shard-router';
import { parseGuards } from './config.js';
import type { RebalanceConfig } from './config.js';
import { MigratorMetrics } from './metrics.js';
import { Rebalancer } from './rebalancer.js';

const mig = (i: number, o: Partial<Migration> = {}): Migration =>
  ({ migrationId: `m_${String(i).padStart(3, '0')}`, tenantId: `t${i}`, sourceShard: 's1', targetShard: 's4', state: 'PLANNED', queued: true, progress: {}, ...o }) as Migration;

function lab(o: { kind?: RebalancePlan['kind']; n?: number; guardValue?: number | 'error'; leader?: boolean; remaining?: number } = {}) {
  const plan = { planId: 'rb_1', kind: o.kind ?? 'add_shard', shardId: 's4', state: 'RUNNING', batchSize: 2, maxParallel: 2, tenantPrefix: null, pausedReason: null, totals: {}, startedAt: new Date(Date.now() - 1000), finishedAt: null } as unknown as RebalancePlan;
  const ms = Array.from({ length: o.n ?? 4 }, (_, i) => mig(i));
  const shardStates: Record<string, string> = { s1: 'active', s4: o.kind === 'drain_shard' ? 'active' : 'spare' };
  const updates: { shard: string; state: string }[] = [];
  const plans = {
    list: async () => (['RUNNING', 'PAUSED'].includes(plan.state) ? [plan] : []),
    migrationsOf: async () => ms.map((m) => ({ ...m })),
    release: async (_: string, ids: string[]) => {
      for (const id of ids) Object.assign(ms.find((m) => m.migrationId === id)!, { queued: false });
      return ids.length;
    },
    setState: async (_: string, from: string[], to: string, x: { pausedReason?: string; totals?: object } = {}) => {
      if (!from.includes(plan.state)) return null;
      Object.assign(plan, { state: to, pausedReason: x.pausedReason ?? plan.pausedReason, totals: { ...plan.totals, ...x.totals }, finishedAt: ['DONE', 'ABORTED'].includes(to) ? new Date() : null });
      return { ...plan };
    },
    mergeTotals: async (_: string, t: object) => void Object.assign(plan.totals, t),
    topUp: async () => 0,
  };
  const directory = {
    q: async () => (o.leader === false ? [] : [{ owner: 'me', token: '1' }]),
    shards: async () => Object.entries(shardStates).map(([shardId, state]) => ({ shardId, state })),
    updateShard: async (shard: string, p: { state: string }) => {
      updates.push({ shard, state: p.state });
      shardStates[shard] = p.state;
    },
    counts: async () => ({ s4: { active: o.remaining ?? 0, migrating: 0, overrides: 0 } }),
  };
  const fetchFn = (async () => {
    if (o.guardValue === 'error') throw new Error('ECONNREFUSED');
    return new Response(JSON.stringify({ status: 'success', data: { resultType: 'vector', result: o.guardValue === undefined ? [] : [{ metric: {}, value: [0, String(o.guardValue)] }] } }));
  }) as unknown as typeof fetch;
  const cfg: RebalanceConfig = { enabled: true, tickMs: 1000, leaseMs: 1000, prometheusUrl: 'http://prom', guards: [{ name: 'p99', query: 'x', max: 1 }], guardOnError: 'pause' };
  const metrics = new MigratorMetrics();
  const r = new Rebalancer(cfg, plans as any, directory as any, 'me', metrics, () => undefined, fetchFn);
  const setGuard = (v: number | 'error' | undefined) => (o.guardValue = v);
  return { r, plan, ms, updates, metrics, setGuard, cfg };
}

describe('Rebalancer', () => {
  it('releases a batch (max_parallel), then the next only when the batch is moved; guards checked at each boundary', async () => {
    const { r, ms, plan } = lab({ guardValue: 0.2 });
    await r.tick();
    expect(ms.map((m) => m.queued)).toEqual([false, false, true, true]);
    await r.tick(); // batch 0 still moving: nothing more
    expect(ms.filter((m) => !m.queued)).toHaveLength(2);
    Object.assign(ms[0], { state: 'DONE' });
    Object.assign(ms[1], { state: 'CLEANUP' });
    await r.tick();
    expect(ms.map((m) => m.queued)).toEqual([false, false, false, false]);
    expect(plan.totals).toMatchObject({ batch: 2, batches: 2 });
    expect(r.describe().last_guards).toEqual([{ name: 'p99', value: 0.2, max: 1, ok: true }]);
  });

  it('a guard over its bound pauses the plan before the batch; resumed, it goes on', async () => {
    const { r, ms, plan, metrics, setGuard } = lab({ guardValue: 3 });
    await r.tick();
    expect(plan.state).toBe('PAUSED');
    expect(plan.pausedReason).toBe('guard:p99');
    expect(plan.totals.last_pause).toMatchObject({ value: 3, max: 1, batch: 0 });
    expect(ms.every((m) => m.queued)).toBe(true);
    expect(await metrics.registry.metrics()).toContain('ep_rebalance_paused{plan="rb_1",reason="guard:p99"} 1');
    setGuard(0.1);
    Object.assign(plan, { state: 'RUNNING', pausedReason: null });
    await r.tick();
    expect(ms.filter((m) => !m.queued)).toHaveLength(2);
  });

  it('a failing guard query pauses (REBALANCE_GUARD_ON_ERROR=pause) or is ignored', async () => {
    const a = lab({ guardValue: 'error' });
    await a.r.tick();
    expect(a.plan.state).toBe('PAUSED');
    const b = lab({ guardValue: 'error' });
    b.cfg.guardOnError = 'ignore';
    await b.r.tick();
    expect(b.plan.state).toBe('RUNNING');
    expect(b.ms.filter((m) => !m.queued)).toHaveLength(2);
  });

  it('add_shard: when every tenant is moved the shard becomes active and the plan DONE', async () => {
    const { r, ms, plan, updates } = lab({ n: 2 });
    for (const m of ms) Object.assign(m, { queued: false, state: 'DONE', progress: { rows_copied: 10, applied: 2 } });
    await r.tick();
    expect(updates).toEqual([{ shard: 's4', state: 'active' }]);
    expect(plan.state).toBe('DONE');
    expect(plan.totals).toMatchObject({ moved: 2, aborted: 0, rows_moved: 24, shard_state: 'active' });
  });

  it('drain_shard: marked draining first; retired at the end only when nothing is left on it', async () => {
    const a = lab({ kind: 'drain_shard', n: 1 });
    await a.r.tick();
    expect(a.updates).toEqual([{ shard: 's4', state: 'draining' }]);
    Object.assign(a.ms[0], { state: 'DONE' });
    await a.r.tick();
    expect(a.updates.at(-1)).toEqual({ shard: 's4', state: 'retired' });
    expect(a.plan.totals).toMatchObject({ retired: true });
    const b = lab({ kind: 'drain_shard', n: 1, remaining: 3 });
    Object.assign(b.ms[0], { queued: false, state: 'ABORTED' });
    await b.r.tick();
    expect(b.plan.state).toBe('DONE');
    expect(b.plan.totals).toMatchObject({ retired: false, remaining_on_shard: 3, aborted: 1 });
  });

  it('not the leader: does nothing', async () => {
    const { r, ms } = lab({ leader: false });
    await r.tick();
    expect(ms.every((m) => m.queued)).toBe(true);
    expect(r.describe().leader).toBe(false);
  });
});

describe('REBALANCE_GUARDS', () => {
  it('unset = the defaults, off = none, JSON replaces; anything else is refused', () => {
    expect(parseGuards(undefined).map((g) => g.name)).toEqual(['ingest_p99_s', 'ingest_error_ratio', 'replica_lag_s', 'shard_tx_p99_s']);
    expect(parseGuards('off')).toEqual([]);
    expect(parseGuards('[{"name":"x","query":"up","max":1}]')).toEqual([{ name: 'x', query: 'up', max: 1 }]);
    expect(() => parseGuards('[{"name":"x"}]')).toThrow(/REBALANCE_GUARDS/);
  });
});
