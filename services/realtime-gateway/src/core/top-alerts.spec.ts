// Step 7: top-N with __other__ and top_changed, __total__ subscriptions, the alert store and the alerts channel.
import type { AlertRecord } from '../state/alert-store.js';
import { AlertStore, parseAlertKey } from '../state/alert-store.js';
import type { AggregateIn } from '../state/series-store.js';
import { SeriesStore } from '../state/series-store.js';
import type { Transport } from '../transport/types.js';
import { Session } from './session.js';
import { SubscriptionIndex, mergePending } from './subscriptions.js';
import { rankTop, referenceWindow } from './top.js';

const M = 60_000;
const T0 = 1_800_000_000_000 - (1_800_000_000_000 % M);
const NOW = T0 + 5 * M;

const rec = (o: Partial<AggregateIn> = {}): AggregateIn => ({
  tenant_id: 'acme', type: 'a', window: '1m', window_start: T0, window_end: T0 + M, src_partition: 0, cnt: 1, value_cnt: 1, sum_value: 10,
  min_value: 10, max_value: 10, version: 2, is_final: false, watermark_ms: null, emitted_at: T0, ...o,
});
const alert = (o: Partial<AlertRecord> = {}): AlertRecord => ({
  tenant_id: 'acme', rule_id: 'r_1', rule_name: 'orders', rule_version: 1, alert_id: `r_1:${T0}`, seq: 1, transition: 'PENDING', state: 'PENDING',
  window_start: T0, window_end: T0 + M, value: 12, threshold: 10, reason: null, severity: 'warning', occurred_at: NOW - 1000, ...o,
});

function session(tenant: string) {
  const out: any[] = [];
  const t: Transport = { kind: 'ws', send: (f) => out.push(JSON.parse(f)), bufferedBytes: () => 0, close: () => {}, terminate: () => {}, heartbeat: () => {} };
  return { s: new Session({ tenant, kh: '0123456789abcdef', ip: 'x', transport: t, clientMsg: { ratePerS: 10, burst: 10 } }), out };
}

function setup(recentMs = 3_600_000) {
  const store = new SeriesStore([{ name: '1m', slideMs: M, retain: 3 }]);
  const alerts = new AlertStore();
  const index = new SubscriptionIndex(store, null, {}, { now: () => NOW, alerts: { store: alerts, recentMs } });
  return { store, alerts, index };
}
const topSub = (id: string, top: number, o: Record<string, unknown> = {}) => ({ type: 'subscribe' as const, id, channel: 'aggregates' as const, metric: 'count' as const, window: '1m', types: ['*'], top, ...o });
const alertsSub = (id: string) => ({ type: 'subscribe' as const, id, channel: 'alerts' as const, metric: 'count' as const, window: '', types: [] });
const cells = (f: any) => Object.fromEntries(f.data.map((c: any) => [c.key, c.v]));

describe('top-N (step 7.1)', () => {
  // T0 is complete (every type final), T0+1m is filling: c leads the current window but ranks by T0.
  function seed(store: SeriesStore) {
    store.apply(rec({ type: 'a', cnt: 10, is_final: true, version: 3 }));
    store.apply(rec({ type: 'b', cnt: 5, is_final: true, version: 3 }));
    store.apply(rec({ type: 'c', cnt: 1, is_final: true, version: 3 }));
    store.apply(rec({ type: 'c', window_start: T0 + M, window_end: T0 + 2 * M, cnt: 50 }));
  }

  it('ranks by the newest complete window; a type without a cell there counts 0; ties by name', () => {
    const { store } = setup();
    seed(store);
    expect(referenceWindow(store, 'acme', '1m')).toBe(T0);
    expect(rankTop(store, 'acme', '1m', 'count', 2)).toEqual(['a', 'b']);
    expect(rankTop(store, 'acme', '1m', 'count', 9)).toEqual(['a', 'b', 'c']);
    store.apply(rec({ type: 'd', window_start: T0 + M, window_end: T0 + 2 * M }));
    store.apply(rec({ type: 'e', window_start: T0 + M, window_end: T0 + 2 * M }));
    expect(rankTop(store, 'acme', '1m', 'count', 5)).toEqual(['a', 'b', 'c', 'd', 'e']); // d, e: 0 at T0, by name
    expect(rankTop(store, 'acme', '1m', 'max', 5).slice(3)).toEqual(['d', 'e']); // non-additive: no cell -> last
  });

  it('without a complete window the newest one is the reference', () => {
    const { store } = setup();
    store.apply(rec({ type: 'a', cnt: 1 }));
    store.apply(rec({ type: 'b', cnt: 9 }));
    expect(rankTop(store, 'acme', '1m', 'count', 1)).toEqual(['b']);
  });

  it('snapshot: the top types\' cells, __other__ per window (the rest), and the top list', () => {
    const { store, index } = setup();
    seed(store);
    const { s, out } = session('acme');
    index.subscribe(s, topSub('t', 2));
    expect(out[0]).toMatchObject({ type: 'snapshot', seq: 1, top: ['a', 'b'] });
    expect(cells(out[0])).toEqual({ [`a|${T0}`]: 10, [`b|${T0}`]: 5, [`__other__|${T0}`]: 1, [`__other__|${T0 + M}`]: 50 });
    expect(out[0].data.find((c: any) => c.t === '__other__' && c.ws === T0)).toMatchObject({ f: true });
  });

  it('updates: a top type\'s cell as is; any other type\'s change only as __other__; nothing about the rest', () => {
    const { store, index } = setup();
    seed(store);
    const { s, out } = session('acme');
    index.subscribe(s, topSub('t', 2));
    out.length = 0;
    store.apply(rec({ type: 'b', window_start: T0 + M, window_end: T0 + 2 * M, cnt: 3 }));
    expect(out.map(cells)).toEqual([{ [`b|${T0 + M}`]: 3 }, { [`__other__|${T0 + M}`]: 50 }]);
    out.length = 0;
    store.apply(rec({ type: 'c', window_start: T0 + M, window_end: T0 + 2 * M, cnt: 60, version: 4 }));
    expect(out.map(cells)).toEqual([{ [`__other__|${T0 + M}`]: 60 }]); // c itself never goes out
    expect(out.every((f) => f.top_changed === undefined)).toBe(true);
    expect(out.map((f) => f.seq)).toEqual([4]);
  });

  it('membership change: top_changed with the new list, every cell of the type that entered, removes for the one that left, all __other__', () => {
    const { store, index } = setup();
    seed(store);
    store.apply(rec({ type: 'b', window_start: T0 + M, window_end: T0 + 2 * M, cnt: 3 }));
    const { s, out } = session('acme');
    index.subscribe(s, topSub('t', 2));
    out.length = 0;
    store.apply(rec({ type: 'c', cnt: 100, is_final: true, version: 9 })); // c: 100 at T0 -> top [c, a]
    const f = out[0];
    expect(f).toMatchObject({ type: 'update', top_changed: true, top: ['c', 'a'] });
    expect(cells(f)).toEqual({ [`c|${T0}`]: 100, [`c|${T0 + M}`]: 50, [`__other__|${T0}`]: 5, [`__other__|${T0 + M}`]: 3 });
    expect(f.remove.sort()).toEqual([`b|${T0 + M}`, `b|${T0}`].sort());
    // a client applying snapshot + updates holds exactly what a fresh snapshot shows
    const fresh = session('acme');
    index.subscribe(fresh.s, topSub('t2', 2));
    expect(fresh.out[0].top).toEqual(['c', 'a']);
  });

  it('__other__ only for additive metrics; __total__ can be subscribed like a type', () => {
    const { store, index } = setup();
    seed(store);
    const a = session('acme');
    index.subscribe(a.s, topSub('t', 1, { metric: 'max' }));
    expect(a.out[0].data.some((c: any) => c.t === '__other__')).toBe(false);
    const b = session('acme');
    index.subscribe(b.s, { type: 'subscribe', id: 'tot', channel: 'aggregates', metric: 'count', window: '1m', types: ['__total__'] });
    expect(cells(b.out[0])).toEqual({ [`__total__|${T0}`]: 16, [`__total__|${T0 + M}`]: 50 });
    store.apply(rec({ type: 'zzz', window_start: T0 + M, window_end: T0 + 2 * M, cnt: 4 }));
    expect(cells(b.out.at(-1))).toEqual({ [`__total__|${T0 + M}`]: 54 });
  });

  it('a top group is per (tenant, spec, metric, N): another tenant\'s types never rank', () => {
    const { store, index } = setup();
    seed(store);
    store.apply(rec({ tenant_id: 'globex', type: 'x', cnt: 999, is_final: true, version: 3 }));
    const { s, out } = session('acme');
    index.subscribe(s, topSub('t', 5));
    expect(out[0].top).toEqual(['a', 'b', 'c']);
  });

  it('paused: a top_changed merged into pending keeps the newest top list for the later update', () => {
    const sub: any = { pending: new Map(), pendingRemove: new Set(), needsSnapshot: false };
    mergePending(sub, [{ key: 'c|1', t: 'c', ws: 1, v: 1, f: false, dts: 0 }], ['b|1'], 100, ['c', 'a']);
    mergePending(sub, [{ key: 'c|1', t: 'c', ws: 1, v: 2, f: false, dts: 0 }], [], 100);
    expect(sub.pendingTop).toEqual(['c', 'a']);
    expect(sub.pending.get('c|1').v).toBe(2);
  });
});

describe('AlertStore (step 7.2)', () => {
  it('applies in order; a relay duplicate (same episode, seq not higher) and an older episode are stale', () => {
    const st = new AlertStore();
    const seen: any[] = [];
    st.onChange((c) => seen.push(c));
    expect(st.apply(alert())).toBe('applied');
    expect(st.apply(alert({ seq: 2, transition: 'FIRING', state: 'FIRING' }))).toBe('applied');
    expect(st.apply(alert())).toBe('stale'); // [r1, r2, r1] from an at-least-once relay
    expect(st.apply(alert({ seq: 2, transition: 'FIRING', state: 'FIRING' }))).toBe('stale');
    expect(st.apply(alert({ alert_id: `r_1:${T0 - M}`, window_start: T0 - M }))).toBe('stale');
    expect(st.apply(alert({ alert_id: `r_1:${T0 + 3 * M}`, window_start: T0 + 3 * M }))).toBe('applied'); // a new episode
    expect(st.get('acme', 'r_1')).toMatchObject({ key: 'r_1', seq: 1, state: 'PENDING', window_start: T0 + 3 * M });
    expect(seen).toHaveLength(3);
  });

  it('a tombstone removes the rule; removing an unknown rule is a no-op', () => {
    const st = new AlertStore();
    const seen: any[] = [];
    st.onChange((c) => seen.push(c));
    st.apply(alert());
    expect(st.remove('acme', 'r_1')).toBe('removed');
    expect(st.remove('acme', 'r_1')).toBe('absent');
    expect(st.size).toBe(0);
    expect(seen.at(-1)).toEqual({ tenant: 'acme', ruleId: 'r_1', alert: null });
    expect(parseAlertKey('acme|r_1')).toEqual({ tenant: 'acme', ruleId: 'r_1' });
    expect(parseAlertKey('nokey')).toBeNull();
  });

  it('snapshot: FIRING, PENDING, recent RESOLVED (newest first); no OK, no old RESOLVED, no other tenant', () => {
    const st = new AlertStore();
    st.apply(alert({ rule_id: 'r_p', alert_id: 'p', occurred_at: NOW - 10 }));
    st.apply(alert({ rule_id: 'r_f', alert_id: 'f', seq: 2, transition: 'FIRING', state: 'FIRING', occurred_at: NOW - 20 }));
    st.apply(alert({ rule_id: 'r_r', alert_id: 'r', seq: 3, transition: 'RESOLVED', state: 'RESOLVED', occurred_at: NOW - 5_000 }));
    st.apply(alert({ rule_id: 'r_old', alert_id: 'o', seq: 3, transition: 'RESOLVED', state: 'RESOLVED', occurred_at: NOW - 3_600_001 }));
    st.apply(alert({ rule_id: 'r_ok', alert_id: 'k', seq: 2, transition: 'PENDING_CANCELLED', state: 'OK' }));
    st.apply(alert({ tenant_id: 'globex', rule_id: 'r_g', alert_id: 'g', transition: 'FIRING', state: 'FIRING' }));
    expect(st.snapshot('acme', NOW, 3_600_000).map((a) => a.rule_id)).toEqual(['r_f', 'r_p', 'r_r']);
  });
});

describe('alerts channel (step 7.2)', () => {
  it('snapshot from the store, then one update per change (latest per rule), remove on a tombstone; seq continues', () => {
    const { alerts, index } = setup(60_000);
    alerts.apply(alert({ transition: 'FIRING', state: 'FIRING', seq: 2 }));
    const { s, out } = session('acme');
    index.subscribe(s, alertsSub('al'));
    expect(out[0]).toMatchObject({ type: 'snapshot', sub: 'al', seq: 1, ts: NOW, channel: 'alerts', rate_hz: 0, recent_ms: 60_000 });
    expect(out[0].data.map((a: any) => [a.key, a.state])).toEqual([['r_1', 'FIRING']]);
    alerts.apply(alert({ transition: 'RESOLVED', state: 'RESOLVED', seq: 3 }));
    alerts.remove('acme', 'r_1');
    expect(out.slice(1).map((f) => [f.type, f.seq, f.data.map((a: any) => a.state), f.remove])).toEqual([
      ['update', 2, ['RESOLVED'], undefined],
      ['update', 3, [], ['r_1']],
    ]);
  });

  it('tenant isolation: another tenant\'s alerts never reach the subscription', () => {
    const { alerts, index } = setup();
    const a = session('acme');
    index.subscribe(a.s, alertsSub('al'));
    alerts.apply(alert({ tenant_id: 'globex' }));
    expect(a.out).toHaveLength(1);
    expect(a.out[0].data).toEqual([]);
  });

  it('paused connection: changes merge per rule and go out as one update on resume', () => {
    const { alerts, index } = setup();
    const { s, out } = session('acme');
    index.subscribe(s, alertsSub('al'));
    const sub = index.sub(s, 'al')!;
    // what sendUpdate does while the connection is paused (core/backpressure.ts says 'queue')
    alerts.apply(alert());
    index.queue(sub, [alerts.get('acme', 'r_1')!], []);
    alerts.apply(alert({ seq: 2, transition: 'FIRING', state: 'FIRING' }));
    index.queue(sub, [alerts.get('acme', 'r_1')!], []);
    out.length = 0;
    index.resume(s);
    expect(out).toHaveLength(1);
    expect(out[0].data.map((a: any) => a.state)).toEqual(['FIRING']);
  });

  it('a resume that asks for another channel or N is spec_changed', () => {
    const store = new SeriesStore([{ name: '1m', slideMs: M, retain: 3 }]);
    const resumes: string[] = [];
    const index = new SubscriptionIndex(store, null, { onResume: (r) => resumes.push(r) }, {
      now: () => NOW, boot: 'b1', resume: { enabled: true, ttlMs: 30_000, frames: 64, ringBytes: 262_144, maxBytes: 1 << 26 },
    });
    const a = session('acme');
    index.subscribe(a.s, topSub('t', 3));
    index.removeSession(a.s, true);
    const b = session('acme');
    index.subscribe(b.s, topSub('t', 4, { resume: { session: a.s.id, boot: 'b1', seq: 1 } }));
    expect(resumes).toEqual(['spec_changed']);
  });
});
