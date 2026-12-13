import { Registry } from '@prometheus-io/client';
import { Canary, canaryMetrics } from './canary.ts';
import { loadConfig } from './config.ts';
import { Deadman, deadmanMetrics } from './deadman.ts';

function setup(o: { status?: number; found?: (ids: string[]) => string[]; failLookup?: boolean; maxPending?: number } = {}) {
  let now = 1_000_000;
  const registry = new Registry();
  const lost: string[] = [];
  const c = new Canary({
    send: async () => (o.status === undefined ? { status: 202 } : { status: o.status }),
    lookup: async (ids) => {
      if (o.failLookup) throw new Error('clickhouse down');
      return new Set(o.found ? o.found(ids) : ids);
    },
    now: () => now,
    metrics: canaryMetrics([registry]),
    graceMs: 60_000,
    maxPending: o.maxPending ?? 100,
    onLost: (id) => lost.push(id),
  });
  const value = async (name: string) => (await registry.getSingleMetricAsString(name)).split('\n').filter((l) => l.startsWith(name) && !l.startsWith(`${name}_created`)).map((l) => Number(l.split(' ').pop()));
  return { c, registry, lost, advance: (ms: number) => void (now += ms), value };
}

describe('canary', () => {
  it('an acknowledged event found in ClickHouse is verified, with its visibility time', async () => {
    const s = setup();
    expect(await s.c.sendOne()).toBe('acked');
    s.advance(3_000);
    expect(await s.c.verify()).toEqual({ verified: 1, lost: 0 });
    expect(await s.value('ep_canary_verified_total')).toEqual([1]);
    expect(s.c.pending.size).toBe(0);
    expect((await s.registry.getSingleMetricAsString('ep_canary_visibility_seconds'))).toMatch(/ep_canary_visibility_seconds_bucket\{le="3"\} 1/);
  });

  it('not found yet: pending within the grace, LOST after it (and counted once)', async () => {
    const s = setup({ found: () => [] });
    await s.c.sendOne();
    s.advance(30_000);
    expect(await s.c.verify()).toEqual({ verified: 0, lost: 0 });
    s.advance(31_000);
    expect(await s.c.verify()).toEqual({ verified: 0, lost: 1 });
    expect(await s.c.verify()).toEqual({ verified: 0, lost: 0 });
    expect(await s.value('ep_canary_lost_total')).toEqual([1]);
    expect(s.lost).toHaveLength(1);
  });

  it('a failed lookup declares nothing lost, even past the grace', async () => {
    const s = setup({ failLookup: true });
    await s.c.sendOne();
    s.advance(120_000);
    expect(await s.c.verify()).toEqual({ verified: 0, lost: 0 });
    expect(s.c.pending.size).toBe(1);
    expect(await s.value('ep_canary_check_errors_total')).toEqual([1]);
  });

  it('a rejected event (503) is never pending: an availability problem, not a loss', async () => {
    const s = setup({ status: 503 });
    expect(await s.c.sendOne()).toBe('rejected');
    expect(s.c.pending.size).toBe(0);
    expect((await s.registry.getSingleMetricAsString('ep_canary_rejected_total'))).toMatch(/reason="503"\} 1/);
  });

  it('stops sending while too many are pending (bounded memory)', async () => {
    const s = setup({ found: () => [], maxPending: 2 });
    await s.c.sendOne();
    await s.c.sendOne();
    expect(await s.c.sendOne()).toBe('skipped');
  });
});

describe('deadman', () => {
  it('alarms once after the silence, resolves on the next heartbeat', () => {
    let now = 0;
    const m = deadmanMetrics([new Registry()]);
    const d = new Deadman({ silenceMs: 180_000, now: () => now, startedAt: 0, metrics: m });
    now = 60_000;
    expect(d.beat()).toBeNull();
    now = 200_000;
    expect(d.check()).toBeNull(); // 140 s of silence
    now = 241_000;
    expect(d.check()).toMatchObject({ kind: 'alarm', silentForMs: 181_000, lastBeatAt: 60_000 });
    now = 260_000;
    expect(d.check()).toBeNull(); // once
    now = 300_000;
    expect(d.beat()).toMatchObject({ kind: 'resolved', silentForMs: 240_000 });
    expect(d.state.alarmed).toBe(false);
  });

  it('a deadman that never hears anything alarms (counted from its start)', () => {
    let now = 0;
    const d = new Deadman({ silenceMs: 180_000, now: () => now, startedAt: 0 });
    now = 181_000;
    expect(d.check()).toMatchObject({ kind: 'alarm', lastBeatAt: null });
  });
});

describe('config', () => {
  it('canary needs its key; deadman does not; ports default per mode', () => {
    expect(() => loadConfig({})).toThrow(/CANARY_API_KEY/);
    expect(loadConfig({ CANARY_API_KEY: 'k' }).port).toBe(8120);
    expect(loadConfig({ MODE: 'deadman' }).port).toBe(8121);
    expect(() => loadConfig({ MODE: 'both' })).toThrow(/MODE/);
  });
});
