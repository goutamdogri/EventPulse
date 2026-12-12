import type { AggregateIn } from '../state/series-store.js';
import { SeriesStore } from '../state/series-store.js';
import type { Transport } from '../transport/types.js';
import { Session } from './session.js';
import { SubscriptionIndex } from './subscriptions.js';

const M = 60_000;
const T0 = 1_800_000_000_000 - (1_800_000_000_000 % M);
const NOW = T0 + 5 * M;

const rec = (o: Partial<AggregateIn> = {}): AggregateIn => ({
  tenant_id: 'acme', type: 'a', window: '1m', window_start: T0, window_end: T0 + M, src_partition: 0, cnt: 1, value_cnt: 1, sum_value: 10,
  min_value: 10, max_value: 10, version: 2, is_final: false, watermark_ms: null, emitted_at: T0, ...o,
});

function session(tenant: string) {
  const out: any[] = [];
  const t: Transport = { kind: 'ws', send: (f) => out.push(JSON.parse(f)), bufferedBytes: () => 0, close: () => {}, terminate: () => {}, heartbeat: () => {} };
  return { s: new Session({ tenant, kh: '0123456789abcdef', ip: 'x', transport: t, clientMsg: { ratePerS: 10, burst: 10 } }), out };
}

function setup() {
  const store = new SeriesStore([{ name: '1m', slideMs: M, retain: 3 }, { name: '1h', slideMs: 60 * M, retain: 24 }]);
  const snaps: number[] = [];
  const index = new SubscriptionIndex(store, null, { onSnapshot: (x) => snaps.push(x.cells) }, { now: () => NOW });
  return { store, index, snaps };
}
const sub = (id: string, o: Record<string, unknown> = {}) => ({ type: 'subscribe' as const, id, channel: 'aggregates' as const, metric: 'count' as const, window: '1m', types: ['a'], ...o });

describe('SubscriptionIndex', () => {
  it('snapshot: every retained cell of every type in the filter, projected, oldest first, seq 1', () => {
    const { store, index, snaps } = setup();
    store.apply(rec({ type: 'a', window_start: T0 + M, cnt: 2 }));
    store.apply(rec({ type: 'a', window_start: T0, cnt: 1, is_final: true, version: 3 }));
    store.apply(rec({ type: 'b', cnt: 7, emitted_at: T0 + 1234 }));
    store.apply(rec({ type: 'zzz', cnt: 9 })); // not in the filter
    const { s, out } = session('acme');
    index.subscribe(s, sub('s1', { types: ['b', 'a', 'missing'] }));
    expect(out[0]).toEqual({
      type: 'snapshot', sub: 's1', seq: 1, ts: NOW, window: '1m', metric: 'count', rate_hz: 0, truncated: false,
      data: [
        { key: `a|${T0}`, t: 'a', ws: T0, v: 1, f: true, dts: T0 },
        { key: `a|${T0 + M}`, t: 'a', ws: T0 + M, v: 2, f: false, dts: T0 },
        { key: `b|${T0}`, t: 'b', ws: T0, v: 7, f: false, dts: T0 + 1234 }, // dts: the newest emitted_at behind the cell
      ],
    });
    expect(snaps).toEqual([3]);
  });

  it('updates reach only subscriptions of the same tenant, spec and type; seq increases', () => {
    const { store, index } = setup();
    const a = session('acme');
    const b = session('globex');
    index.subscribe(a.s, sub('s1'));
    index.subscribe(a.s, sub('s2', { types: ['other'] }));
    index.subscribe(a.s, sub('s3', { window: '1h' }));
    index.subscribe(b.s, sub('s1'));
    store.apply(rec({ cnt: 4 }));
    store.apply(rec({ cnt: 5, version: 3 }));
    const ups = a.out.filter((f) => f.type === 'update');
    expect(ups).toEqual([
      { type: 'update', sub: 's1', seq: 2, ts: NOW, data: [{ key: `a|${T0}`, t: 'a', ws: T0, v: 4, f: false, dts: T0 }] },
      { type: 'update', sub: 's1', seq: 3, ts: NOW, data: [{ key: `a|${T0}`, t: 'a', ws: T0, v: 5, f: false, dts: T0 }] },
    ]);
    expect(b.out.filter((f) => f.type === 'update')).toEqual([]);
  });

  it('evictions go out as remove keys, in the frame of the new window', () => {
    const { store, index } = setup();
    const a = session('acme');
    store.apply(rec({ window_start: T0 }));
    index.subscribe(a.s, sub('s1'));
    store.apply(rec({ window_start: T0 + 3 * M, window_end: T0 + 4 * M }));
    const ups = a.out.filter((f) => f.type === 'update');
    expect(ups).toHaveLength(1);
    expect(ups[0]).toMatchObject({ type: 'update', sub: 's1', seq: 2, data: [{ ws: T0 + 3 * M }], remove: [`a|${T0}`] });
  });

  it('the metric projection is per subscription', () => {
    const { store, index } = setup();
    const a = session('acme');
    index.subscribe(a.s, sub('c'));
    index.subscribe(a.s, sub('avg', { metric: 'avg' }));
    store.apply(rec({ cnt: 3, value_cnt: 2, sum_value: 9 }));
    expect(a.out.filter((f) => f.type === 'update').map((f) => [f.sub, f.data[0].v])).toEqual([
      ['c', 3],
      ['avg', 4.5],
    ]);
  });

  it('unsubscribe and session end stop updates', () => {
    const { store, index } = setup();
    const a = session('acme');
    index.subscribe(a.s, sub('s1'));
    index.subscribe(a.s, sub('s2'));
    expect(index.size).toBe(2);
    expect(index.unsubscribe(a.s, 's1')).toBe(true);
    expect(index.unsubscribe(a.s, 's1')).toBe(false);
    store.apply(rec());
    expect(a.out.filter((f) => f.type === 'update').map((f) => f.sub)).toEqual(['s2']);
    index.removeSession(a.s);
    expect(index.size).toBe(0);
    store.apply(rec({ version: 9 }));
    expect(a.out.filter((f) => f.type === 'update')).toHaveLength(1);
  });

  it('snapshot says truncated when the tenant hit the type cap', () => {
    const store = new SeriesStore([{ name: '1m', slideMs: M, retain: 3 }], 1);
    const index = new SubscriptionIndex(store, null);
    store.apply(rec({ type: 'a' }));
    store.apply(rec({ type: 'b' }));
    const a = session('acme');
    index.subscribe(a.s, sub('s1'));
    expect(a.out[0].truncated).toBe(true);
  });
});
