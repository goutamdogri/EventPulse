// Serialize once, payload bounds (plan step 9.6, unit). Frames built from a shared body must be byte-identical to
// JSON.stringify of the whole frame; split frames keep latest-wins and contiguous seq; the snapshot cache never
// serves data older than the last change.
import type { AggregateIn } from '../state/series-store.js';
import { SeriesStore, project } from '../state/series-store.js';
import type { Transport } from '../transport/types.js';
import type { WireItem } from './scheduler.js';
import { Session } from './session.js';
import { SubscriptionIndex } from './subscriptions.js';
import { SnapshotCache, UpdatePayload, round6, spliceJson, updateFrame } from './wire.js';

const M = 60_000;
const T0 = 1_800_000_000_000 - (1_800_000_000_000 % M);

// a small seeded PRNG: the property test is reproducible
function prng(seed: number) {
  return () => {
    seed = (seed * 1_103_515_245 + 12_345) % 2 ** 31;
    return seed / 2 ** 31;
  };
}
const ID_CHARS = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-';
const TYPE_CHARS = ['a', 'Z', '.', '|', '"', '\\', 'é', '漢', '😀', '\n', ' '];

describe('updateFrame (serialize once)', () => {
  it('is byte-identical to JSON.stringify of the whole frame (500 random frames)', () => {
    const r = prng(42);
    const pick = <T>(xs: readonly T[]) => xs[Math.floor(r() * xs.length)];
    for (let i = 0; i < 500; i++) {
      const id = Array.from({ length: 1 + Math.floor(r() * 32) }, () => pick([...ID_CHARS])).join('');
      const data: WireItem[] = Array.from({ length: Math.floor(r() * 20) }, () => {
        const t = Array.from({ length: 1 + Math.floor(r() * 6) }, () => pick(TYPE_CHARS)).join('');
        const ws = T0 - Math.floor(r() * 60) * M;
        return { key: `${t}|${ws}`, t, ws, v: r() < 0.1 ? null : r() < 0.5 ? Math.floor(r() * 1e9) : r() * 1e6 - 5e5, f: r() < 0.5, dts: T0 + Math.floor(r() * 1e5) };
      });
      const remove = r() < 0.3 ? data.slice(0, 2).map((c) => `${(c as { key: string }).key}x`) : [];
      const top = r() < 0.3 ? ['x', 'y"', '漢'] : undefined;
      const seq = 1 + Math.floor(r() * 1e6);
      const ts = T0 + Math.floor(r() * 1e6);
      const p = new UpdatePayload(data, remove, top);
      const frame: Record<string, unknown> = { type: 'update', sub: id, seq, ts, data };
      if (remove.length) frame.remove = remove;
      if (top) {
        frame.top_changed = true;
        frame.top = top;
      }
      const f = updateFrame(id, seq, ts, p);
      const expected = JSON.stringify(frame);
      expect(f.text).toBe(expected);
      expect(f.bytes).toBe(Buffer.byteLength(expected));
    }
  });

  it('serializes the shared body once for any number of members', () => {
    const calls: (number | null)[] = [];
    const p = new UpdatePayload([{ key: 'a|1', t: 'a', ws: 1, v: 1, f: false, dts: 1 }], []);
    for (let i = 0; i < 1000; i++) updateFrame(`s${i}`, i + 1, T0, p, (_k, s) => calls.push(s));
    expect(calls.filter((c) => c !== null)).toHaveLength(1);
    expect(calls.filter((c) => c === null)).toHaveLength(999);
  });
});

describe('spliceJson', () => {
  it('equals JSON.stringify of the merged object, undefined fields left out', () => {
    const raw = JSON.stringify([{ a: 1 }, 'x"y']);
    const cases: [Record<string, unknown>, Record<string, unknown> | undefined][] = [
      [{ type: 'snapshot', sub: 's', seq: 1 }, { truncated: false, top: ['a'], reason: undefined }],
      [{}, undefined],
      [{ a: undefined }, {}],
      [{ x: 1 }, { resumed: false }],
    ];
    for (const [head, tail] of cases) expect(spliceJson(head, 'data', raw, tail)).toBe(JSON.stringify({ ...head, data: JSON.parse(raw), ...tail }));
  });
});

describe('round6', () => {
  it('keeps 6 significant digits, integers untouched', () => {
    expect(round6(0.1 + 0.2)).toBe(0.3);
    expect(round6(2 / 3)).toBe(0.666667);
    expect(round6(123456789)).toBe(123456789);
    expect(round6(1234567.891)).toBe(1234570);
    expect(project({ cnt: 3, value_cnt: 3, sum: 0.1 + 0.2 + 0.4, min: 0.1, max: 0.4 } as never, 'avg')).toBe(0.233333);
  });
});

describe('SnapshotCache', () => {
  it('builds once per view until the route changes or the ttl passes', () => {
    let now = 0;
    const cache = new SnapshotCache(25, () => now);
    let builds = 0;
    const build = () => (builds++, [{ key: `k${builds}` }] as unknown as WireItem[]);
    expect(cache.get('acme\u00001m', 'count', build).json).toBe('[{"key":"k1"}]');
    expect(cache.get('acme\u00001m', 'count', build).json).toBe('[{"key":"k1"}]');
    expect(builds).toBe(1);
    cache.get('acme\u00001m', 'sum', build);
    expect(builds).toBe(2);
    cache.invalidate('acme\u00001m');
    expect(cache.get('acme\u00001m', 'count', build).json).toBe('[{"key":"k3"}]');
    now = 30; // one tick later: rebuilt, and everything older was dropped
    cache.get('other\u00001m', 'count', build);
    expect(cache.size).toBe(1);
    expect(cache.get('acme\u00001m', 'count', build).json).toBe('[{"key":"k5"}]');
  });
});

// --- through the index -----------------------------------------------------------------------------------------

const rec = (o: Partial<AggregateIn> = {}): AggregateIn => ({
  tenant_id: 'acme', type: 'a', window: '1m', window_start: T0, window_end: T0 + M, src_partition: 0, cnt: 1, value_cnt: 1, sum_value: 10,
  min_value: 10, max_value: 10, version: 2, is_final: false, watermark_ms: null, emitted_at: T0, ...o,
});
function session(tenant = 'acme') {
  const out: any[] = [];
  const raw: string[] = [];
  let buffered = 0;
  const t: Transport = { kind: 'ws', send: (f) => (raw.push(f), out.push(JSON.parse(f))), bufferedBytes: () => buffered, close: () => {}, terminate: () => {}, heartbeat: () => {} };
  return { s: new Session({ tenant, kh: '0123456789abcdef', ip: 'x', transport: t, clientMsg: { ratePerS: 10, burst: 10 } }), out, raw, setBuffered: (n: number) => (buffered = n) };
}
const TYPES = Array.from({ length: 20 }, (_, i) => `t${String(i).padStart(2, '0')}`);
const sub = (id: string, o: Record<string, unknown> = {}) => ({ type: 'subscribe' as const, id, channel: 'aggregates' as const, metric: 'count' as const, window: '1m', types: TYPES, ...o });
const updates = (out: any[]) => out.filter((f) => f.type === 'update');

function setup(maxCellsPerFrame = 100) {
  const store = new SeriesStore([{ name: '1m', slideMs: M, retain: 30 }]);
  const ser = { update: 0, updateReuse: 0, snapshot: 0, snapshotReuse: 0 };
  const index = new SubscriptionIndex(
    store,
    { rateHz: 4, tickMs: 25, now: Date.now, random: () => 0.5 },
    { onSerialize: (k, s) => (ser[s === null ? (`${k}Reuse` as const) : k] += 1) },
    { maxCellsPerFrame },
  );
  index.start();
  return { store, index, ser };
}
/** n x 20 types changed cells (versions above anything before) */
function burst(store: SeriesStore, windows: number, version: number, cnt = version): void {
  for (const type of TYPES) for (let w = 0; w < windows; w++) store.apply(rec({ type, window_start: T0 - w * M, window_end: T0 - w * M + M, cnt, version }));
}

beforeEach(() => {
  vi.useFakeTimers({ now: T0 + 30_000 });
});
afterEach(() => {
  vi.useRealTimers();
});

describe('payload bounds (GW_MAX_CELLS_PER_FRAME) and serialize once through the index', () => {
  it('a 600-cell change goes out as 6 frames of <= 100 cells, one per slot, key order, seq contiguous', () => {
    const { store, index } = setup(100);
    const a = session();
    index.subscribe(a.s, sub('s1'));
    burst(store, 30, 2);
    vi.advanceTimersByTime(250); // one slot: only the first part
    expect(updates(a.out)).toHaveLength(1);
    vi.advanceTimersByTime(2_000);
    const ups = updates(a.out);
    expect(ups).toHaveLength(6);
    expect(ups.every((u) => u.data.length <= 100)).toBe(true);
    expect(ups.map((u) => u.seq)).toEqual([2, 3, 4, 5, 6, 7]);
    const keys = ups.flatMap((u) => u.data.map((c: { key: string }) => c.key));
    expect(new Set(keys).size).toBe(600);
    // key order across frames: every key of a frame sorts before every key of the next one
    const ranges = ups.map((u) => u.data.map((c: { key: string }) => c.key).sort());
    for (let i = 1; i < ranges.length; i++) expect(ranges[i - 1].at(-1) < ranges[i][0]).toBe(true);
    index.stop();
  });

  it('latest wins across a split: a newer value of a held key replaces it before it is sent', () => {
    const { store, index } = setup(100);
    const a = session();
    index.subscribe(a.s, sub('s1'));
    burst(store, 30, 2, 1);
    vi.advanceTimersByTime(250);
    // the last key in key order is still held: change it twice
    store.apply(rec({ type: 't19', window_start: T0 - 29 * M, window_end: T0 - 28 * M, cnt: 7, version: 4 }));
    store.apply(rec({ type: 't19', window_start: T0 - 29 * M, window_end: T0 - 28 * M, cnt: 9, version: 6 }));
    vi.advanceTimersByTime(2_000);
    const sent = updates(a.out).flatMap((u) => u.data).filter((c: { key: string }) => c.key === `t19|${T0 - 29 * M}`);
    expect(sent.map((c: { v: number }) => c.v)).toEqual([9]);
    index.stop();
  });

  it('three members of one group: one body serialization per frame, frames equal but for sub/seq', () => {
    const { store, index, ser } = setup(1000);
    const xs = [session(), session(), session()];
    xs.forEach((x, i) => index.subscribe(x.s, sub(`m${i}`)));
    burst(store, 2, 2);
    vi.advanceTimersByTime(300);
    expect(ser.update).toBe(1);
    expect(ser.updateReuse).toBe(2);
    const bodies = xs.map((x) => updates(x.out)[0]).map(({ sub: _s, seq: _q, ...rest }) => rest);
    expect(bodies[1]).toEqual(bodies[0]);
    expect(bodies[2]).toEqual(bodies[0]);
    index.stop();
  });

  it('snapshots of one view share one serialization until the next change', () => {
    const { store, index, ser } = setup(1000);
    burst(store, 2, 2);
    const xs = Array.from({ length: 5 }, () => session());
    xs.forEach((x, i) => index.subscribe(x.s, sub(`r${i}`)));
    expect(ser.snapshot).toBe(1);
    expect(ser.snapshotReuse).toBe(4);
    store.apply(rec({ type: 't00', cnt: 99, version: 10 }));
    const late = session();
    index.subscribe(late.s, sub('late'));
    expect(ser.snapshot).toBe(2); // invalidated by the change
    const snap = late.out.find((f) => f.type === 'snapshot');
    expect(snap.data.find((c: { key: string }) => c.key === `t00|${T0}`).v).toBe(99);
    index.stop();
  });

  it('pending state after a pause goes out in frames of <= max, back to back', () => {
    const { store, index } = setup(100);
    const a = session();
    const bp = { admit: () => (paused ? ('queue' as const) : ('send' as const)) };
    let paused = false;
    index.backpressure = bp as never;
    index.subscribe(a.s, sub('s1'));
    paused = true;
    burst(store, 30, 2);
    vi.advanceTimersByTime(3_000);
    expect(updates(a.out)).toHaveLength(0);
    paused = false;
    index.resume(a.s);
    const ups = updates(a.out);
    expect(ups).toHaveLength(6);
    expect(ups.every((u) => u.data.length <= 100)).toBe(true);
    expect(ups.map((u) => u.seq)).toEqual([2, 3, 4, 5, 6, 7]);
    index.stop();
  });
});
