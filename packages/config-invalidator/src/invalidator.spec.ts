import { Registry } from '@prometheus-io/client';
import type { DecodedConfigChanged } from '@eventpulse/outbox';
import { ConfigInvalidator, GapTracker, InvalidationMetrics, invalidatorConfigFromEnv, pinAssignment } from './index.js';
import type { Invalidatable } from './index.js';

class Spy implements Invalidatable {
  calls: [string, number | null | undefined][] = [];
  flushes = 0;
  async invalidate(key: string, v?: number | null) {
    this.calls.push([key, v]);
  }
  clearL1() {
    this.flushes++;
  }
}

const ev = (o: Partial<DecodedConfigChanged>): DecodedConfigChanged => ({
  eventId: 'e1',
  tenantId: 'acme',
  version: 7,
  changedAt: new Date(Date.now() - 250),
  config: {},
  kind: 'tenant_config',
  entityId: null,
  entityVersion: 0,
  deleted: false,
  entity: null,
  limits: {},
  endpointIds: [],
  ...o,
});

function make(decode: (b: Buffer) => Promise<DecodedConfigChanged>, onDirectory?: (kind: string, epoch: number | null, ringId: string | null) => void) {
  const cfg = new Spy();
  const key = new Spy();
  const endpoint = new Spy();
  const reg = new Registry();
  const inv = new ConfigInvalidator({
    kafka: {} as never,
    topic: 'config.changed',
    service: 'ingest-api',
    serde: { decode },
    targets: { cfg, key, endpoint },
    maxGapMs: 30_000,
    probeIntervalMs: 1_000,
    metrics: new InvalidationMetrics(reg),
    onDirectory,
  });
  return { inv, cfg, key, endpoint, reg };
}
const msg = (headers: Record<string, string> = {}) => ({ key: Buffer.from('acme'), value: Buffer.from('x'), headers: Object.fromEntries(Object.entries(headers).map(([k, v]) => [k, Buffer.from(v)])) });

describe('ConfigInvalidator.handle', () => {
  it('S6-F5: directory kinds go to onDirectory (epoch, ring id), never invalidate a tenant, decoded or not', async () => {
    const seen: unknown[] = [];
    const t = make(async () => ev({ kind: 'ring', tenantId: '__directory__', version: 41, entityId: 'limiter', entityVersion: 5 }), (...a) => void seen.push(a));
    expect(await t.inv.handle(msg())).toBe('applied');
    const u = make(async () => {
      throw new Error('registry unavailable');
    }, (...a) => void seen.push(a));
    expect(await u.inv.handle({ ...msg({ kind: 'shard_map', version: '42' }), key: Buffer.from('__directory__') })).toBe('fallback');
    expect(seen).toEqual([['ring', 41, 'limiter'], ['shard_map', 42, null]]);
    expect([t.cfg.calls, t.key.calls, u.cfg.calls, u.key.calls].every((c) => c.length === 0)).toBe(true);
    // a failing hook is logged, never thrown (the poll catches up)
    const w = make(async () => ev({ kind: 'shard_map', tenantId: '__directory__' }), () => {
      throw new Error('boom');
    });
    expect(await w.inv.handle(msg())).toBe('applied');
  });

  it.each([
    ['tenant_config', { cfg: [['acme', 7]], key: [], endpoint: [] }],
    ['limits', { cfg: [['acme', 7]], key: [], endpoint: [] }],
    ['endpoint', { cfg: [['acme', 7]], key: [], endpoint: [['e_1', 7]] }],
    ['api_key', { cfg: [], key: [['h1', 7]], endpoint: [] }],
    ['rule', { cfg: [], key: [], endpoint: [] }],
  ] as const)('kind %s', async (kind, want) => {
    const entityId = kind === 'endpoint' ? 'e_1' : kind === 'api_key' ? 'h1' : kind === 'rule' ? 'r_1' : null;
    const t = make(async () => ev({ kind, entityId }));
    expect(await t.inv.handle(msg())).toBe(kind === 'rule' ? 'ignored' : 'applied');
    expect({ cfg: t.cfg.calls, key: t.key.calls, endpoint: t.endpoint.calls }).toEqual(want);
  });

  it('undecodable: tenant from the Kafka key and version from the header; key / endpoint caches flush L1', async () => {
    const t = make(async () => {
      throw new Error('registry unavailable');
    });
    expect(await t.inv.handle(msg({ kind: 'limits', version: '9' }))).toBe('fallback');
    expect(t.cfg.calls).toEqual([['acme', 9]]);
    await t.inv.handle(msg({ kind: 'api_key', version: '10' }));
    expect(t.key.flushes).toBe(1);
    expect(t.cfg.calls).toHaveLength(1);
    await t.inv.handle(msg({ kind: 'endpoint', version: '11' }));
    expect(t.endpoint.flushes).toBe(1);
    expect(t.cfg.calls.at(-1)).toEqual(['acme', 11]);
    expect(t.inv.counts).toMatchObject({ limits_fallback: 1, api_key_fallback: 1, endpoint_fallback: 1 });
  });

  it('metrics: lag histogram and events by kind / outcome', async () => {
    const t = make(async () => ev({ kind: 'limits' }));
    await t.inv.handle(msg());
    const text = await t.reg.metrics();
    expect(text).toMatch(/ep_cache_invalidation_events_total\{kind="limits",outcome="applied"\} 1/);
    expect(text).toMatch(/ep_cache_invalidation_lag_seconds_count\{kind="limits"\} 1/);
    expect(text).toMatch(/ep_cache_invalidation_lag_seconds_bucket\{le="0.5",kind="limits"\} 1/);
  });

  it('group id: one per service, host and process', () => {
    const t = make(async () => ev({}));
    expect(t.inv.groupId).toMatch(new RegExp(`^cfg-inval-ingest-api-.+-${process.pid}$`));
  });
});

describe('pinAssignment (start without a gap)', () => {
  it('every assigned partition starts at the tracked position: the end offsets read at start, then after each consumed message', () => {
    const g = new GapTracker(30_000, 0);
    g.start([{ partition: 0, high: '5' }, { partition: 1, high: '0' }]);
    g.consumed(0, '7');
    expect(pinAssignment([{ topic: 't', partition: 0 }, { topic: 't', partition: 1 }, { topic: 't', partition: 2 }], g.positionsSnapshot())).toEqual([
      { topic: 't', partition: 0, offset: 8 },
      { topic: 't', partition: 1, offset: 0 },
      { topic: 't', partition: 2 },
    ]);
  });
});

describe('GapTracker', () => {
  const highs = (...h: number[]) => h.map((high, partition) => ({ partition, high: String(high) }));

  it('caught up = assigned and at the high watermark of every partition', () => {
    const g = new GapTracker(30_000, 0);
    g.start(highs(5, 0));
    expect(g.isCaughtUp(true, highs(5, 0))).toBe(true);
    expect(g.isCaughtUp(false, highs(5, 0))).toBe(false);
    expect(g.isCaughtUp(true, highs(6, 0))).toBe(false);
    g.consumed(0, '5');
    expect(g.isCaughtUp(true, highs(6, 0))).toBe(true);
    g.consumed(0, '2'); // never moves back
    expect(g.positionsSnapshot()).toEqual({ 0: '6', 1: '0' });
  });

  it('first caught-up probe flushes (ready); later, a gap longer than maxGapMs flushes once', () => {
    const g = new GapTracker(30_000, 0);
    expect(g.probe(false, 1_000)).toBe('none');
    expect(g.probe(true, 2_000)).toBe('ready');
    expect(g.probe(true, 3_000)).toBe('none');
    expect(g.probe(false, 20_000)).toBe('none');
    expect(g.probe(true, 32_000)).toBe('none'); // 29 s: within the gap
    expect(g.probe(false, 50_000)).toBe('none');
    expect(g.probe(true, 62_001)).toBe('gap'); // 30.001 s since the last caught-up probe
    expect(g.probe(true, 63_000)).toBe('none');
  });
});

describe('env', () => {
  it('defaults and validation', () => {
    expect(invalidatorConfigFromEnv({})).toEqual({ enabled: true, topic: 'config.changed', maxGapMs: 30_000, probeIntervalMs: 1_000 });
    expect(invalidatorConfigFromEnv({ CFG_INVALIDATION: 'off', CONFIG_TOPIC: 't' })).toMatchObject({ enabled: false, topic: 't' });
    expect(() => invalidatorConfigFromEnv({ CFG_INVALIDATION: 'maybe' })).toThrow(/CFG_INVALIDATION/);
  });
});
