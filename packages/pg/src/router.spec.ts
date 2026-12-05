import { Registry } from '@prometheus-io/client';
import { ReadRouter, ReadRouterMetrics, primaryOnlyRouter } from './router.js';
import type { LagReading } from './lag.js';
import { readContextMiddleware, readSourceSummary, requestedConsistency, runWithReadContext } from './context.js';
import { readRoutingFromEnv } from './replica-reads.js';

const NOW = 1_000_000;
const db = (name: string, rows: unknown[] | Error) => {
  const calls: string[] = [];
  return {
    calls,
    async query(text: string) {
      calls.push(text);
      if (rows instanceof Error) throw rows;
      return { rows: rows as any[], rowCount: (rows as unknown[]).length };
    },
    name,
  };
};
const probeOf = (r: Partial<LagReading> | null) => ({
  fresh: (maxAgeMs: number, now = NOW) => {
    if (!r) return { lagS: null, ok: false, at: null, error: 'none' };
    const full = { lagS: 0.5, ok: true, at: NOW, error: null, ...r };
    return full.at === null || now - full.at > maxAgeMs ? { ...full, ok: false } : full;
  },
});

function router(o: { replica?: ReturnType<typeof db> | null; probe?: Partial<LagReading> | null; maxLagMs?: number; primary?: ReturnType<typeof db> } = {}) {
  const primary = o.primary ?? db('primary', [{ v: 'p', version: 9 }]);
  const replica = o.replica === null ? undefined : (o.replica ?? db('replica', [{ v: 'r', version: 9 }]));
  const registry = new Registry();
  const r = new ReadRouter({
    service: 'svc', primary, replica, probe: o.probe === undefined ? probeOf({}) : probeOf(o.probe),
    maxLagMs: o.maxLagMs ?? 3000, probeMaxAgeMs: 3000, metrics: new ReadRouterMetrics(registry), clock: () => NOW,
  });
  return { r, primary, replica, registry };
}

describe('ReadRouter.decide (before the query)', () => {
  it.each([
    ['primary class, healthy replica', { }, 'primary', 'primary', 'class_primary'],
    ['tolerant, healthy replica', {}, 'tolerant', 'replica', 'ok'],
    ['tolerant, no replica configured', { replica: null }, 'tolerant', 'primary', 'no_replica'],
    ['tolerant, no probe reading', { probe: null }, 'tolerant', 'primary', 'probe_down'],
    ['tolerant, probe failing', { probe: { ok: false } }, 'tolerant', 'primary', 'probe_down'],
    ['tolerant, probe reading too old', { probe: { at: NOW - 10_000 } }, 'tolerant', 'primary', 'probe_down'],
    ['tolerant, lag above the limit', { probe: { lagS: 3.5 } }, 'tolerant', 'primary', 'lag'],
    ['tolerant, lag exactly at the limit', { probe: { lagS: 3 } }, 'tolerant', 'replica', 'ok'],
    ['tolerant, limit 0 (replica only when perfectly caught up)', { probe: { lagS: 0.001 }, maxLagMs: 0 }, 'tolerant', 'primary', 'lag'],
  ] as const)('%s', (_n, o, cls, target, reason) => {
    expect(router(o as never).r.decide(cls)).toEqual({ target, reason });
  });
});

describe('ReadRouter.read (after the query)', () => {
  it('a healthy tolerant read is answered by the replica; the primary is not touched', async () => {
    const { r, primary, replica, registry } = router();
    const out = await r.read('SELECT 1', [], { route: 'x.get', class: 'tolerant' });
    expect(out).toMatchObject({ source: 'replica', reason: 'ok', rows: [{ v: 'r', version: 9 }] });
    expect(primary.calls).toHaveLength(0);
    expect(replica!.calls).toHaveLength(1);
    expect(await registry.metrics()).toMatch(/ep_pg_read_route_total\{service="svc",route="x.get",class="tolerant",target="replica",reason="ok"\} 1/);
  });

  it('a primary-class read never touches the replica', async () => {
    const { r, replica } = router();
    expect(await r.read('SELECT 1', [], { route: 'x', class: 'primary' })).toMatchObject({ source: 'primary', reason: 'class_primary' });
    expect(replica!.calls).toHaveLength(0);
  });

  it('a replica error falls back to the primary once', async () => {
    const { r, primary } = router({ replica: db('replica', new Error('canceling statement due to conflict with recovery')) });
    expect(await r.read('SELECT 1', [], { route: 'x', class: 'tolerant' })).toMatchObject({ source: 'primary', reason: 'replica_error', rows: [{ v: 'p', version: 9 }] });
    expect(primary.calls).toHaveLength(1);
  });

  it('a primary error is the caller\'s (no retry loop)', async () => {
    const { r } = router({ primary: db('primary', new Error('down')), probe: { lagS: 99 } });
    await expect(r.read('SELECT 1', [], { route: 'x', class: 'tolerant' })).rejects.toThrow('down');
  });

  it('min version: an older replica row re-reads the primary; an equal or newer one is kept; bigint works', async () => {
    const stale = router({ replica: db('replica', [{ version: 4 }]) });
    expect(await stale.r.read('q', [], { route: 'cfg', class: 'tolerant', minVersion: 5, versionOf: (x: any) => x.version })).toMatchObject({ source: 'primary', reason: 'min_version', rows: [{ v: 'p', version: 9 }] });
    const fresh = router({ replica: db('replica', [{ version: 5 }]) });
    expect(await fresh.r.read('q', [], { route: 'cfg', class: 'tolerant', minVersion: 5, versionOf: (x: any) => x.version })).toMatchObject({ source: 'replica' });
    const big = router({ replica: db('replica', [{ version: '4' }]) });
    expect(await big.r.read('q', [], { route: 'cfg', class: 'tolerant', minVersion: 5n, versionOf: (x: any) => BigInt(x.version) })).toMatchObject({ reason: 'min_version' });
    // no requirement (null / 0): the replica row is kept whatever its version
    expect(await stale.r.read('q', [], { route: 'cfg', class: 'tolerant', minVersion: 0, versionOf: (x: any) => x.version })).toMatchObject({ source: 'replica' });
  });

  it('min version without versionOf is a programming error', async () => {
    await expect(router().r.read('q', [], { route: 'cfg', class: 'tolerant', minVersion: 1 })).rejects.toThrow(/versionOf/);
  });

  it('an empty replica answer is confirmed on the primary only with primaryOnEmpty', async () => {
    const a = router({ replica: db('replica', []), primary: db('primary', [{ k: 'new' }]) });
    expect(await a.r.read('q', [], { route: 'key', class: 'tolerant', primaryOnEmpty: true })).toMatchObject({ source: 'primary', reason: 'not_found', rows: [{ k: 'new' }] });
    const b = router({ replica: db('replica', []) });
    expect(await b.r.read('q', [], { route: 'list', class: 'tolerant' })).toMatchObject({ source: 'replica', rows: [] });
  });

  it('accept() can reject the replica answer', async () => {
    const { r } = router();
    expect(await r.read('q', [], { route: 'ep', class: 'tolerant', accept: () => false })).toMatchObject({ source: 'primary', reason: 'rejected' });
    expect(await r.read('q', [], { route: 'ep', class: 'tolerant', accept: () => true })).toMatchObject({ source: 'replica' });
  });

  it('primaryOnlyRouter: every class on the primary, reason no_replica for tolerant', async () => {
    const p = db('primary', [{ a: 1 }]);
    const r = primaryOnlyRouter('svc', p);
    expect(await r.read('q', [], { route: 'x', class: 'tolerant' })).toMatchObject({ source: 'primary', reason: 'no_replica' });
    expect(r.hasReplica).toBe(false);
  });
});

describe('read context', () => {
  it('records the answering node per request; strong by default', async () => {
    const { r } = router();
    await runWithReadContext(async () => {
      expect(readSourceSummary()).toBeNull();
      expect(requestedConsistency()).toBe('strong');
      await r.read('q', [], { route: 'x', class: 'tolerant' });
      expect(readSourceSummary()).toBe('replica');
      await r.read('q', [], { route: 'x', class: 'primary' });
      expect(readSourceSummary()).toBe('mixed');
    });
    expect(readSourceSummary()).toBeNull(); // outside any request
  });

  it('middleware: ?consistency=eventual, 400 on a bad value, X-EP-Read-Source set at writeHead', async () => {
    const mw = readContextMiddleware();
    const res = () => {
      const h: Record<string, string> = {};
      const o = { statusCode: 200, headersSent: false, body: '', setHeader: (k: string, v: string) => void (h[k] = v), writeHead: () => o, end: (b?: string) => void (o.body = b ?? ''), h };
      return o;
    };
    const bad = res();
    let called = false;
    mw({ url: '/x?consistency=maybe' }, bad, () => void (called = true));
    expect(called).toBe(false);
    expect(bad.statusCode).toBe(400);

    const ok = res();
    const { r } = router();
    await new Promise<void>((done) => {
      mw({ url: '/x?consistency=eventual' }, ok, async () => {
        expect(requestedConsistency()).toBe('eventual');
        await r.read('q', [], { route: 'x', class: 'tolerant' });
        ok.writeHead(200);
        done();
      });
    });
    expect(ok.h['X-EP-Read-Source']).toBe('replica');

    const none = res();
    mw({ url: '/healthz' }, none, () => none.writeHead(200));
    expect(none.h['X-EP-Read-Source']).toBeUndefined();
  });
});

describe('readRoutingFromEnv', () => {
  it('derives the replica from a PgBouncer URL; READ_REPLICA=off disables it; validates numbers', () => {
    expect(readRoutingFromEnv({ DATABASE_URL: 'postgres://u@h:6432/eventpulse' })).toEqual({ replicaUrl: 'postgres://u@h:6432/eventpulse_ro', maxLagMs: 3000, probeMs: 1000 });
    expect(readRoutingFromEnv({ DATABASE_URL: 'postgres://u@h:6432/eventpulse', READ_REPLICA: 'off' }).replicaUrl).toBeUndefined();
    expect(readRoutingFromEnv({ DATABASE_URL: 'postgres://u@h:5434/eventpulse' }).replicaUrl).toBeUndefined();
    expect(readRoutingFromEnv({}).replicaUrl).toBeUndefined();
    expect(readRoutingFromEnv({ DATABASE_URL: 'x' }).replicaUrl).toBeUndefined();
    expect(() => readRoutingFromEnv({ REPLICA_MAX_LAG_MS: '-1' })).toThrow(/REPLICA_MAX_LAG_MS/);
    expect(() => readRoutingFromEnv({ READ_REPLICA: 'maybe' })).toThrow(/READ_REPLICA/);
  });
});
