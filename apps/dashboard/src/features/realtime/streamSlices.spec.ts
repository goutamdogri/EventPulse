import { describe, expect, it } from 'vitest';
import type { WireAlert, WireCell, WireUsage } from '@eventpulse/realtime-protocol';
import { setupStore } from '../../app/store';
import { FrameBuffer } from './frameBuffer';
import { framesFlushed, realtimeStopped, subscriptionEnded, type FlushPayload, type SubBatch } from './realtimeActions';
import { SERIES_CAP, parseCellKey, pushCapped, seriesSlice, type Series } from '../series/seriesSlice';
import { makeSelectSeriesColumns, makeSelectTopTypes } from '../series/selectors';
import { alertsSlice, alertsSelectors } from '../alerts/alertsSlice';
import { usageSlice } from '../demo/usageSlice';

// Step 2's reducers, buffer and selectors as pure functions (and through a real store where Immer matters).

const cell = (t: string, ws: number, v: number | null, dts = ws + 1_000): WireCell => ({
  key: `${t}|${ws}`,
  t,
  ws,
  v,
  f: false,
  dts,
});
const snapAgg = (sub: string, data: WireCell[], top?: string[]): SubBatch => ({
  sub,
  channel: 'aggregates',
  snapshot: { data, window: '1m', metric: 'count', truncated: false, ...(top ? { top } : {}) },
  upserts: [],
  removes: [],
});
const updAgg = (sub: string, upserts: WireCell[], removes: string[] = []): SubBatch => ({
  sub,
  channel: 'aggregates',
  upserts,
  removes,
});
const flush = (...batches: SubBatch[]): FlushPayload => ({ receivedAt: 1, batches });
const reduceSeries = (state: ReturnType<typeof seriesSlice.reducer> | undefined, ...batches: SubBatch[]) =>
  seriesSlice.reducer(state, framesFlushed(flush(...batches)));
const M = 60_000;

describe('pushCapped', () => {
  it('[G42.cap] appends, replaces and inserts in order, and never exceeds the cap (oldest leave first)', () => {
    const s: Pick<Series, 't' | 'v'> = { t: [], v: [] };
    for (let i = 0; i < 10; i++) pushCapped(s, i * 10, i, 5);
    expect(s.t).toEqual([50, 60, 70, 80, 90]);
    pushCapped(s, 70, 700, 5); // replace
    pushCapped(s, 65, 650, 5); // insert, then trim the oldest
    expect(s.t).toEqual([60, 65, 70, 80, 90]);
    expect(s.v).toEqual([6, 650, 700, 8, 9]);
  });

  it('parses cell keys at the LAST "|" (types may contain one)', () => {
    expect(parseCellKey('a|b|1700000000000')).toEqual({ type: 'a|b', ws: 1700000000000 });
    expect(parseCellKey('nope')).toBeNull();
  });
});

describe('seriesSlice', () => {
  it('a snapshot replaces the subscription, updates upsert by window, remove deletes a point and an empty series', () => {
    let st = reduceSeries(undefined, snapAgg('s', [cell('a', M, 1), cell('a', 0, 0), cell('b', 0, 5)]));
    expect(st.ids).toEqual(['s:a', 's:b']);
    expect(st.entities['s:a']).toMatchObject({ t: [0, M], v: [0, 1], window: '1m', metric: 'count' });

    st = reduceSeries(st, updAgg('s', [cell('a', M, 7), cell('a', 2 * M, 2)], ['b|0']));
    expect(st.entities['s:a']).toMatchObject({ t: [0, M, 2 * M], v: [0, 7, 2] });
    expect(st.entities['s:b']).toBeUndefined();

    st = reduceSeries(st, snapAgg('s', [cell('c', 0, 3)]));
    expect(st.ids).toEqual(['s:c']); // the old series of the subscription are gone
  });

  it('resync sets and the next snapshot clears resyncing; subscriptionEnded and stop drop the data', () => {
    let st = reduceSeries(undefined, snapAgg('s', [cell('a', 0, 1)]), snapAgg('t', [cell('a', 0, 1)]));
    st = reduceSeries(st, { ...updAgg('s', []), resyncing: true });
    expect(st.subs.s!.resyncing).toBe(true);
    st = reduceSeries(st, snapAgg('s', [cell('a', 0, 2)]));
    expect(st.subs.s!.resyncing).toBe(false);
    st = seriesSlice.reducer(st, subscriptionEnded({ id: 's' }));
    expect(st.ids).toEqual(['t:a']);
    expect(st.subs.s).toBeUndefined();
    expect(seriesSlice.reducer(st, realtimeStopped()).ids).toEqual([]);
  });

  it('[G42.series] bounded memory: 100,000 frames leave at most SERIES_CAP points per series and one entity per type', () => {
    const store = setupStore();
    store.dispatch(framesFlushed(flush(snapAgg('s', [cell('a', 0, 0), cell('b', 0, 0)]))));
    for (let batch = 0; batch < 1_000; batch++) {
      const cells: WireCell[] = [];
      for (let i = 0; i < 100; i++) {
        const n = batch * 100 + i;
        cells.push(cell(n % 2 ? 'a' : 'b', (n >> 1) * M, n));
      }
      store.dispatch(framesFlushed(flush(updAgg('s', cells))));
    }
    const st = store.getState().series;
    expect(st.ids).toEqual(['s:a', 's:b']);
    for (const id of st.ids) {
      const s = st.entities[id]!;
      expect(s.t.length).toBe(SERIES_CAP);
      expect(s.t.every((x, i) => i === 0 || x > s.t[i - 1]!)).toBe(true);
    }
  });
});

describe('selectors', () => {
  it('series columns keep their identity when another series changes, and change when theirs does', () => {
    const store = setupStore();
    store.dispatch(framesFlushed(flush(snapAgg('s', [cell('a', 0, 1), cell('b', 0, 1)]))));
    const selA = makeSelectSeriesColumns();
    const first = selA(store.getState(), 's:a');
    expect(first).toEqual([[0], [1]]);
    store.dispatch(framesFlushed(flush(updAgg('s', [cell('b', M, 2)]))));
    expect(selA(store.getState(), 's:a')).toBe(first);
    store.dispatch(framesFlushed(flush(updAgg('s', [cell('a', M, 2)]))));
    expect(selA(store.getState(), 's:a')).not.toBe(first);
  });

  it("top types: the gateway's list when sent, otherwise by latest value; the same array until the order changes", () => {
    const store = setupStore();
    store.dispatch(framesFlushed(flush(snapAgg('s', [cell('a', 0, 1), cell('b', 0, 9)]))));
    const sel = makeSelectTopTypes();
    const order = sel(store.getState(), 's');
    expect(order).toEqual(['b', 'a']);
    store.dispatch(framesFlushed(flush(updAgg('s', [cell('b', 0, 10)]))));
    expect(sel(store.getState(), 's')).toBe(order);
    store.dispatch(framesFlushed(flush(snapAgg('t', [cell('a', 0, 1), cell('b', 0, 9)], ['a', 'b']))));
    expect(sel(store.getState(), 't')).toEqual(['a', 'b']);
  });
});

describe('frame buffer', () => {
  const channels: Record<string, SubBatch['channel']> = { s: 'aggregates', al: 'alerts', us: 'usage' };
  const buf = () => new FrameBuffer((sub) => channels[sub]);
  const upd = (seq: number, data: WireCell[], remove?: string[]) =>
    ({ type: 'update', sub: 's', seq, ts: 0, data, ...(remove ? { remove } : {}) }) as const;

  it('[G42.buffer] 1,000 updates of one key between flushes become one row with the last value', () => {
    const b = buf();
    for (let i = 1; i <= 1_000; i++) b.add(upd(i, [cell('a', 0, i)]), i);
    expect(b.framesIn).toBe(1_000);
    const p = b.drain();
    expect(p.receivedAt).toBe(1_000);
    expect(p.batches).toHaveLength(1);
    expect(p.batches[0]!.upserts).toEqual([cell('a', 0, 1_000)]);
    expect(b.size).toBe(0);
  });

  it('a snapshot after pending updates wins; remove then re-add keeps the row; add then remove drops it', () => {
    const b = buf();
    b.add(upd(2, [cell('a', 0, 5)]), 1);
    b.add(
      {
        type: 'snapshot',
        sub: 's',
        seq: 3,
        ts: 0,
        window: '1m',
        metric: 'count',
        rate_hz: 4,
        data: [cell('z', 0, 1)],
        truncated: false,
      },
      2,
    );
    b.add(upd(4, [cell('x', 0, 1)], ['z|0']), 3);
    b.add(upd(5, [cell('z', 0, 2)]), 4);
    b.add(upd(6, [cell('y', 0, 1)]), 5);
    b.add(upd(7, [], ['y|0']), 6);
    const [batch] = b.drain().batches;
    expect(batch!.snapshot!.data).toEqual([cell('z', 0, 1)]);
    expect(batch!.upserts.map((c) => c.key).sort()).toEqual(['x|0', 'z|0']);
    expect(batch!.removes).toEqual(['y|0']);
  });

  it('frames of an unknown (unsubscribed) subscription are ignored; resync marks resyncing', () => {
    const b = buf();
    b.add({ ...upd(1, [cell('a', 0, 1)]), sub: 'gone' }, 1);
    b.add({ type: 'resync', sub: 's', seq: 2, ts: 0, reason: 'overflow' }, 2);
    expect(b.drain().batches).toEqual([{ sub: 's', channel: 'aggregates', upserts: [], removes: [], resyncing: true }]);
  });
});

describe('alerts and usage slices', () => {
  const alert = (key: string, state: WireAlert['state'], at: number): WireAlert => ({
    key,
    rule_id: key,
    rule_name: key,
    alert_id: `${key}:0`,
    seq: 1,
    transition: state === 'OK' ? 'PENDING_CANCELLED' : state,
    state,
    window_start: 0,
    window_end: M,
    value: 1,
    threshold: 1,
    reason: null,
    severity: 'warning',
    occurred_at: at,
  });

  it('alerts: firing first, then pending, then resolved; a cancelled pending (OK) and a deleted rule leave', () => {
    let st = alertsSlice.reducer(
      undefined,
      framesFlushed(
        flush({
          sub: 'al',
          channel: 'alerts',
          snapshot: { data: [alert('r1', 'RESOLVED', 3), alert('r2', 'FIRING', 1)], recent_ms: 3_600_000 },
          upserts: [],
          removes: [],
        }),
      ),
    );
    st = alertsSlice.reducer(
      st,
      framesFlushed(
        flush({
          sub: 'al',
          channel: 'alerts',
          upserts: [alert('r3', 'PENDING', 5), alert('r4', 'FIRING', 9)],
          removes: [],
        }),
      ),
    );
    expect(alertsSelectors.selectIds(st)).toEqual(['r4', 'r2', 'r3', 'r1']);
    st = alertsSlice.reducer(
      st,
      framesFlushed(flush({ sub: 'al', channel: 'alerts', upserts: [alert('r3', 'OK', 6)], removes: ['r1'] })),
    );
    expect(alertsSelectors.selectIds(st)).toEqual(['r4', 'r2']);
  });

  it('[G42.usage] usage: merged by second, oldest first, never more than window_s rows', () => {
    const u = (ts: number): WireUsage => ({
      key: String(ts),
      ts,
      accepted: 1,
      rate_limited: 0,
      payload_rejected: null,
    });
    let st = usageSlice.reducer(
      undefined,
      framesFlushed(
        flush({
          sub: 'us',
          channel: 'usage',
          snapshot: { data: [u(2000), u(1000)], window_s: 3 },
          upserts: [],
          removes: [],
        }),
      ),
    );
    st = usageSlice.reducer(
      st,
      framesFlushed(flush({ sub: 'us', channel: 'usage', upserts: [u(3000), u(4000), u(5000)], removes: ['1000'] })),
    );
    expect(st.byTenant['']!.rows.map((r) => r.ts)).toEqual([3000, 4000, 5000]);
    expect(st.byTenant['']!.rows.at(-1)!.payload_rejected).toBeNull(); // null stays null, never 0
  });
});
