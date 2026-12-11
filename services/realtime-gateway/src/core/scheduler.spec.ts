// Throttling and per-key conflation (plan step 3.6), with fake timers: time only moves when the test moves it.
import type { AggregateIn } from '../state/series-store.js';
import { SeriesStore } from '../state/series-store.js';
import type { Transport } from '../transport/types.js';
import { Group, GroupScheduler, MIN_RATE_HZ, effectiveRate, groupKey } from './scheduler.js';
import { Session } from './session.js';
import { SubscriptionIndex } from './subscriptions.js';

const M = 60_000;
const T0 = 1_800_000_000_000 - (1_800_000_000_000 % M);

const rec = (o: Partial<AggregateIn> = {}): AggregateIn => ({
  tenant_id: 'acme', type: 'a', window: '1m', window_start: T0, window_end: T0 + M, src_partition: 0, cnt: 1, value_cnt: 1, sum_value: 10,
  min_value: 10, max_value: 10, version: 2, is_final: false, watermark_ms: null, emitted_at: T0, ...o,
});

function session(tenant = 'acme') {
  const out: any[] = [];
  const t: Transport = { kind: 'ws', send: (f) => out.push(JSON.parse(f)), bufferedBytes: () => 0, close: () => {}, terminate: () => {}, heartbeat: () => {} };
  return { s: new Session({ tenant, kh: '0123456789abcdef', ip: 'x', transport: t, clientMsg: { ratePerS: 10, burst: 10 } }), out };
}
const sub = (id: string, o: Record<string, unknown> = {}) => ({ type: 'subscribe' as const, id, channel: 'aggregates' as const, metric: 'count' as const, window: '1m', types: ['a'], ...o });
const updates = (out: any[]) => out.filter((f) => f.type === 'update');

function setup(rateHz = 4, random = () => 0) {
  const store = new SeriesStore([{ name: '1m', slideMs: M, retain: 3 }]);
  const counts = { in: 0, conflated: 0, sent: 0, cells: 0, overruns: 0 };
  const index = new SubscriptionIndex(store, {
    rateHz,
    tickMs: 25,
    now: Date.now,
    random,
    hooks: {
      onIn: () => counts.in++,
      onConflated: () => counts.conflated++,
      onSent: (n) => {
        counts.sent++;
        counts.cells += n;
      },
      onTick: (_ms, o) => (counts.overruns += o ? 1 : 0),
    },
  });
  index.start();
  return { store, index, counts };
}

beforeEach(() => {
  vi.useFakeTimers({ now: T0 + 10 * M });
});
afterEach(() => {
  vi.useRealTimers();
});

describe('throttling (4 Hz default)', () => {
  it('1000 changes of one key in 1 s -> 4 frames, each with the latest value at its tick', () => {
    // Phase mid-period: slots at 125, 375, 625, 875 ms of the second (phase 0 would put one on both ends of it).
    const { store, index, counts } = setup(4, () => 0.5);
    const a = session();
    index.subscribe(a.s, sub('s1'));
    const valueAtFrame: number[] = [];
    let v = 0;
    for (let i = 1; i <= 1000; i++) {
      v = i;
      store.apply(rec({ cnt: i, version: 2 * i }));
      const before = updates(a.out).length;
      vi.advanceTimersByTime(1);
      if (updates(a.out).length > before) valueAtFrame.push(v);
    }
    const ups = updates(a.out);
    expect(ups).toHaveLength(4);
    // Each frame carries the value current when it was built, never an older one.
    expect(ups.map((u) => u.data[0].v)).toEqual(valueAtFrame);
    expect(ups.map((u) => u.seq)).toEqual([2, 3, 4, 5]);
    vi.advanceTimersByTime(1000);
    expect(updates(a.out).at(-1)!.data[0].v).toBe(1000); // the last change is never lost
    expect(counts.in).toBe(1000);
    expect(counts.conflated).toBeGreaterThan(990);
    index.stop();
  });

  it('3 keys changed between two ticks -> one frame with 3 cells', () => {
    const { store, index, counts } = setup();
    const a = session();
    index.subscribe(a.s, sub('s1', { types: ['a', 'b', 'c'] }));
    for (const t of ['a', 'b', 'c']) store.apply(rec({ type: t }));
    vi.advanceTimersByTime(300);
    const ups = updates(a.out);
    expect(ups).toHaveLength(1);
    expect(ups[0].data.map((d: any) => d.t).sort()).toEqual(['a', 'b', 'c']);
    expect(counts.cells).toBe(3);
  });

  it('a lower version after a higher one never reaches a frame', () => {
    const { store, index } = setup();
    const a = session();
    index.subscribe(a.s, sub('s1'));
    store.apply(rec({ cnt: 9, version: 20 }));
    store.apply(rec({ cnt: 1, version: 3 })); // older replay
    vi.advanceTimersByTime(300);
    store.apply(rec({ cnt: 2, version: 5 }));
    vi.advanceTimersByTime(300);
    const ups = updates(a.out);
    expect(ups).toHaveLength(1);
    expect(ups[0].data[0].v).toBe(9);
  });

  it('a dirty map never replaces a cell with a different, lower-version one', () => {
    const sent: any[] = [];
    const s = new GroupScheduler((_sub, data) => sent.push(data), { tickMs: 25, now: Date.now, random: () => 0 });
    const a = session();
    const subscription = { id: 'x', session: a.s, channel: 'aggregates' as const, spec: '1m', metric: 'count' as const, types: new Set(['a']), rateHz: 4, seq: 1 };
    s.add(subscription, 4);
    s.start();
    const cell = (cnt: number, version: number) => ({ type: 'a', start: T0, end: T0 + M, partials: new Map(), merged: { cnt, value_cnt: 0, sum: 0, min: null, max: null }, final: false, version, dataTs: 0, updatedAt: 0 });
    s.changed({ tenant: 'acme', spec: '1m', type: 'a', cell: cell(9, 20), removed: [] });
    s.changed({ tenant: 'acme', spec: '1m', type: 'a', cell: cell(1, 3), removed: [] });
    vi.advanceTimersByTime(300);
    expect(sent).toEqual([[expect.objectContaining({ v: 9 })]]);
    s.stop();
  });

  it('max_hz=1 -> one frame per second; above the server rate it is clamped and reported', () => {
    const { store, index } = setup();
    const slow = session();
    const greedy = session();
    index.subscribe(slow.s, sub('s', { max_hz: 1 }));
    index.subscribe(greedy.s, sub('g', { max_hz: 100 }));
    expect(slow.out[0].rate_hz).toBe(1);
    expect(greedy.out[0].rate_hz).toBe(4);
    for (let i = 1; i <= 300; i++) {
      store.apply(rec({ cnt: i, version: 2 * i }));
      vi.advanceTimersByTime(10); // 3 s of changes every 10 ms
    }
    vi.advanceTimersByTime(1000);
    expect(updates(slow.out).length).toBeGreaterThanOrEqual(3);
    expect(updates(slow.out).length).toBeLessThanOrEqual(4);
    expect(updates(greedy.out).length).toBeGreaterThanOrEqual(12);
    expect(updates(greedy.out).length).toBeLessThanOrEqual(13);
  });

  it('effectiveRate: default, clamp up to MIN_RATE_HZ and down to the server max, 0 = unthrottled', () => {
    expect(effectiveRate(4, undefined)).toBe(4);
    expect(effectiveRate(4, 2)).toBe(2);
    expect(effectiveRate(4, 0.01)).toBe(MIN_RATE_HZ);
    expect(effectiveRate(4, 50)).toBe(4);
    expect(effectiveRate(0, 2)).toBe(0);
  });

  it('frames of one subscription are never closer than one period (minus a tick) over a long burst', () => {
    const { store, index } = setup(4, Math.random);
    const a = session();
    index.subscribe(a.s, sub('s1'));
    const at: number[] = [];
    for (let i = 1; i <= 2000; i++) {
      store.apply(rec({ cnt: i, version: 2 * i }));
      const n = updates(a.out).length;
      vi.advanceTimersByTime(5);
      if (updates(a.out).length > n) at.push(Date.now());
    }
    const gaps = at.slice(1).map((t, i) => t - at[i]);
    expect(Math.min(...gaps)).toBeGreaterThanOrEqual(250 - 25);
    // 10 s of changes -> at most 4 x 10 + 1 frames
    expect(at.length).toBeLessThanOrEqual(41);
  });

  it('phases spread: due times of 10k groups are flat over the period', () => {
    const buckets = new Array(10).fill(0);
    for (let i = 0; i < 10_000; i++) {
      const g = new Group(`k${i}`, 't', '1m', 'count', new Set(['a']), 4, Math.random() * 250);
      const due = g.nextSlot(T0) - T0;
      buckets[Math.min(9, Math.floor(due / 25))]++;
    }
    for (const b of buckets) {
      expect(b).toBeGreaterThan(850);
      expect(b).toBeLessThan(1150);
    }
  });

  it('GW_RATE_HZ=0 delivers every change at once', () => {
    const { store, index } = setup(0);
    const a = session();
    index.subscribe(a.s, sub('s1'));
    expect(a.out[0].rate_hz).toBe(0);
    for (let i = 1; i <= 5; i++) store.apply(rec({ cnt: i, version: 2 * i }));
    expect(updates(a.out).map((u) => u.data[0].v)).toEqual([1, 2, 3, 4, 5]);
  });

  it('a late tick fires each due group once (no catch-up burst)', () => {
    const { store, index } = setup();
    const a = session();
    index.subscribe(a.s, sub('s1'));
    store.apply(rec({ cnt: 1, version: 2 }));
    // The loop stalls for 2 s: changes pile up; the scheduler's ticks have not run.
    const now = Date.now();
    vi.setSystemTime(now + 2000);
    store.apply(rec({ cnt: 2, version: 4 }));
    index.scheduler.tick();
    expect(updates(a.out)).toHaveLength(1);
    expect(updates(a.out)[0].data[0].v).toBe(2);
    index.scheduler.tick();
    expect(updates(a.out)).toHaveLength(1);
  });
});

describe('groups', () => {
  it('same canonical key -> one group; other types, metric or rate -> another', () => {
    const { index } = setup();
    const a = session();
    const b = session();
    const s1 = index.subscribe(a.s, sub('x', { types: ['b', 'a'] }));
    const s2 = index.subscribe(b.s, sub('y', { types: ['a', 'b'] }));
    const s3 = index.subscribe(b.s, sub('z', { types: ['a'] }));
    const s4 = index.subscribe(b.s, sub('w', { types: ['a'], metric: 'sum' }));
    const s5 = index.subscribe(b.s, sub('v', { types: ['a'], max_hz: 1 }));
    const g = (s: any) => index.scheduler.groupOfSub(s);
    expect(g(s1)).toBe(g(s2));
    expect(new Set([g(s1), g(s3), g(s4), g(s5)]).size).toBe(4);
    expect(index.scheduler.groupCount).toBe(4);
    index.unsubscribe(a.s, 'x');
    expect(index.scheduler.groupCount).toBe(4);
    index.unsubscribe(b.s, 'y');
    expect(index.scheduler.groupCount).toBe(3);
  });

  it('two tenants never share a group, even with the same filter', () => {
    expect(groupKey('acme', 'aggregates', '1m', 'count', ['a'], 4)).not.toBe(groupKey('globex', 'aggregates', '1m', 'count', ['a'], 4));
    const { store, index } = setup();
    const a = session('acme');
    const b = session('globex');
    index.subscribe(a.s, sub('s'));
    index.subscribe(b.s, sub('s'));
    store.apply(rec({ tenant_id: 'acme', cnt: 5 }));
    vi.advanceTimersByTime(300);
    expect(updates(a.out)).toHaveLength(1);
    expect(updates(b.out)).toHaveLength(0);
  });

  it('members of one group get the same frame, each with its own seq', () => {
    const { store, index } = setup();
    const a = session();
    const b = session();
    index.subscribe(a.s, sub('s'));
    store.apply(rec({ cnt: 1, version: 2 }));
    vi.advanceTimersByTime(300);
    index.subscribe(b.s, sub('s'));
    store.apply(rec({ cnt: 2, version: 4 }));
    vi.advanceTimersByTime(300);
    expect(updates(a.out).map((u) => u.seq)).toEqual([2, 3]);
    expect(updates(b.out).map((u) => u.seq)).toEqual([2]);
    expect(updates(a.out)[1].data).toEqual(updates(b.out)[0].data);
  });

  it('a group without members is gone, and nothing is sent for it', () => {
    const { store, index, counts } = setup();
    const a = session();
    index.subscribe(a.s, sub('s'));
    store.apply(rec({ cnt: 1 }));
    index.removeSession(a.s);
    vi.advanceTimersByTime(300);
    expect(index.scheduler.groupCount).toBe(0);
    expect(counts.sent).toBe(0);
  });
});
