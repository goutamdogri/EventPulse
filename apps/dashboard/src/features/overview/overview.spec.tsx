import { act, renderHook, screen, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { OTHER_TYPE, PATH_STATUS, TOTAL_TYPE, type WireCell } from '@eventpulse/realtime-protocol';
import { setupStore, type AppStore } from '../../app/store';
import { server } from '../../mocks/node';
import { renderWithProviders } from '../../test/utils';
import { MockGateway } from '../../realtime/mock';
import type { OutgoingFrame } from '../../realtime/transport';
import type { TicketResult } from '../../realtime/connection';
import {
  clockTicked,
  connectionChanged,
  framesFlushed,
  realtimeStarted,
  type SubBatch,
} from '../realtime/realtimeActions';
import { ColorBook, PALETTE } from './colorBook';
import { FreshnessPanel, FreshnessScale } from './FreshnessPanel';
import { sameList, useThrottled } from './hooks';
import { Overview } from './Overview';
import { OVERVIEW_TOP, OVERVIEW_TOTAL } from './specs';
import { paceOf, selectThroughput } from './throughput';
import { FOCUS_N, lineColor, withFocus, yTop, type ChartLine } from './chartModel';
import userEvent from '@testing-library/user-event';
import { render } from '@testing-library/react';

// Step 4: the Overview's subscriptions, the chart data, colours that follow the type, the throttled table, the
// freshness panel's polling.

const M = 60_000;
const NOW = 1_800_000_000_000 - (1_800_000_000_000 % M) + 30_000; // 30 s into a minute
const MIN = NOW - 30_000; // the open minute

const cell = (t: string, ws: number, v: number, dts = ws + M): WireCell => ({
  key: `${t}|${ws}`,
  t,
  ws,
  v,
  f: dts >= ws + M,
  dts,
});
/** two closed minutes and the open one */
const minutes = (t: string, v: number) => [
  cell(t, MIN - 2 * M, v),
  cell(t, MIN - M, v),
  cell(t, MIN, v / 3, NOW - 500),
];

function snapTop(top: string[], vals: Record<string, number>): SubBatch {
  return {
    sub: OVERVIEW_TOP.id,
    channel: 'aggregates',
    snapshot: {
      data: [...top, OTHER_TYPE].flatMap((t) => minutes(t, vals[t] ?? 1)),
      window: '1m',
      metric: 'count',
      top,
      truncated: false,
    },
    upserts: [],
    removes: [],
    newestDts: NOW - 500,
  };
}
const snapTotal = (v: number): SubBatch => ({
  sub: OVERVIEW_TOTAL.id,
  channel: 'aggregates',
  snapshot: { data: minutes(TOTAL_TYPE, v), window: '1m', metric: 'count', truncated: false },
  upserts: [],
  removes: [],
  newestDts: NOW - 500,
});
const flush = (store: AppStore, ...batches: SubBatch[]) => store.dispatch(framesFlushed({ receivedAt: 0, batches }));

function seeded() {
  const store = setupStore();
  store.dispatch(connectionChanged({ phase: 'open', transport: 'ws', attempt: 0, heartbeatMs: 15_000 }));
  store.dispatch(clockTicked({ gatewayNow: NOW, offsetMs: 0, sinceLastFrameMs: 100 }));
  flush(store, snapTop(['a', 'b', 'c'], { a: 300, b: 200, c: 100, [OTHER_TYPE]: 50 }), snapTotal(650));
  return store;
}

const legendColor = (type: string) =>
  within(screen.getByRole('list', { name: 'Lines' }))
    .getAllByRole('listitem')
    .find((li) => li.dataset.type === type)?.dataset.color;
const tableTypes = () =>
  within(screen.getByRole('table'))
    .getAllByRole('row')
    .slice(1)
    .map((r) => r.dataset.type);

afterEach(() => {
  vi.useRealTimers();
});

describe('Overview', () => {
  it('subscribes with exactly the two specs, and unsubscribes both on unmount', async () => {
    const gw = new MockGateway({ random: () => 0.5 });
    const sent: OutgoingFrame[] = [];
    const store = setupStore(undefined, {
      realtime: {
        transport: async () => () => {
          const tr = gw.transport();
          const send = tr.send.bind(tr);
          tr.send = (f) => {
            sent.push(f);
            send(f);
          };
          return tr;
        },
        getTicket: async (): Promise<TicketResult> => ({ ok: true, ticket: 't' }),
      },
    });
    store.dispatch(realtimeStarted());
    const { unmount } = renderWithProviders(<Overview />, { store });
    await vi.waitFor(() => expect(sent.filter((f) => f.type === 'subscribe')).toHaveLength(2));
    const subs = sent.filter((f) => f.type === 'subscribe').map(({ type: _t, resume: _r, ...spec }) => spec);
    expect(subs).toEqual([OVERVIEW_TOP, OVERVIEW_TOTAL]);
    // the gateway answers with the top types, __other__ and __total__
    await vi.waitFor(() => expect(store.getState().series.subs[OVERVIEW_TOP.id]?.top).toHaveLength(8));
    expect(store.getState().series.entities[`${OVERVIEW_TOP.id}:${OTHER_TYPE}`]).toBeDefined();
    expect(store.getState().series.entities[`${OVERVIEW_TOTAL.id}:${TOTAL_TYPE}`]).toBeDefined();
    unmount();
    expect(sent.filter((f) => f.type === 'unsubscribe').map((f) => (f as { id: string }).id)).toEqual([
      OVERVIEW_TOP.id,
      OVERVIEW_TOTAL.id,
    ]);
    gw.dispose();
  });

  it('"Other types" and "All types" are present and labelled, in the legend and the table', () => {
    renderWithProviders(<Overview />, { store: seeded() });
    expect(screen.getByRole('list', { name: 'Lines' })).toHaveTextContent('Other types');
    expect(screen.getByText('All types', { selector: '[data-type="__total__"]' })).toBeInTheDocument();
    expect(tableTypes()).toEqual(['a', 'b', 'c', OTHER_TYPE, TOTAL_TYPE]);
    const row = within(screen.getByRole('table')).getByRole('rowheader', { name: 'All types' });
    expect(row).toBeInTheDocument();
    // the last complete minute and the share: a = 300 of 650
    const a = within(screen.getByRole('table')).getAllByRole('row')[1]!;
    expect(a).toHaveTextContent('300');
    expect(a).toHaveTextContent('46%');
  });

  it('the open minute is not on the solid line: it is the dashed tail, at its pace, never a dive', () => {
    const store = seeded();
    const total = selectThroughput(store.getState()).lines.find((l) => l.type === TOTAL_TYPE)!;
    expect(total.ys).toEqual([650, 650, null]);
    // 650 / 3 counted in the 29.5 s the data covers: about 440 a minute, not 217
    expect(total.tail).toEqual([
      [MIN - M, 650],
      [MIN, ((650 / 3) * M) / 29_500],
    ]);
    expect(total.open).toEqual({ ws: MIN, count: 650 / 3, coveredS: 29.5 });
    expect(yTop({ lines: [total] })).toBe(1_000); // 650 * 1.08, rounded up to a clean value
  });

  it('focus: the busiest four types in front, the rest muted and drawn first; a focused type alone in front', () => {
    const line = (type: string, kind: ChartLine['kind'] = 'type'): ChartLine => ({
      type,
      kind,
      ys: [],
      tail: null,
      open: null,
      dts: 0,
      label: type,
      color: '#2148c9',
    });
    const ranked = ['t1', 't2', 't3', 't4', 't5', 't6'].map((t) => line(t));
    const all = [...ranked, line(OTHER_TYPE, 'other')];
    const out = withFocus(all, null);
    expect(out.filter((l) => !l.muted).map((l) => l.type)).toEqual(['t1', 't2', 't3', 't4'].slice(0, FOCUS_N));
    expect(out.slice(0, 3).every((l) => l.muted)).toBe(true); // muted first: drawn underneath
    expect(
      withFocus(all, 't6')
        .filter((l) => !l.muted)
        .map((l) => l.type),
    ).toEqual(['t6']);
    expect(withFocus([line(TOTAL_TYPE, 'total')], 't6')[0]!.muted).toBe(false);
    // a muted line keeps its own colour, fainter
    expect(lineColor({ color: '#2148c9', muted: true })).toBe('#2148c955');
    expect(lineColor({ color: '#2148c9', muted: false })).toBe('#2148c9');
  });

  it('the legend brings a line forward: selecting a type pins it, selecting it again lets go', async () => {
    renderWithProviders(<Overview />, { store: seeded() });
    const legend = screen.getByRole('list', { name: 'Lines' });
    const item = (t: string) => legend.querySelector(`[data-type="${t}"]`)!;
    expect(item('b').getAttribute('data-muted')).toBe('false');
    const b = within(item('b') as HTMLElement).getByRole('button', { name: 'b' });
    await userEvent.click(b);
    expect(b).toHaveAttribute('aria-pressed', 'true');
    await userEvent.unhover(b);
    (b as HTMLElement).blur();
    await vi.waitFor(() => expect(item('a').getAttribute('data-muted')).toBe('true'));
    expect(item('b').getAttribute('data-muted')).toBe('false');
    expect(screen.getByText(/b is in front/)).toBeInTheDocument();
    await userEvent.click(b);
    expect(b).toHaveAttribute('aria-pressed', 'false');
  });

  it('the freshness scale: typical and slowest 1% against the 5 s target, said in words too', () => {
    render(<FreshnessScale p50={0.9} p99={2.4} />);
    expect(screen.getByRole('img')).toHaveAccessibleName(
      'Event to chart: typically 0.9 s, slowest 1% 2.4 s, target 5 s',
    );
    expect(screen.getByText('5 s target')).toBeInTheDocument();
  });

  it('pace: the count scaled to a full minute; nothing drawn under 15 s covered', () => {
    expect(paceOf(100, 0, 30_000)).toBe(200);
    expect(paceOf(100, 0, 60_000)).toBe(100);
    expect(paceOf(5, 0, 14_999)).toBeNull();
  });

  it('a type keeps its colour when its rank changes; a newcomer takes a free colour', () => {
    const store = seeded();
    renderWithProviders(<Overview />, { store });
    const before = { a: legendColor('a'), b: legendColor('b'), c: legendColor('c') };
    expect(new Set(Object.values(before)).size).toBe(3);
    act(() => {
      flush(store, { sub: OVERVIEW_TOP.id, channel: 'aggregates', upserts: [], removes: [], top: ['c', 'a', 'b'] });
    });
    expect({ a: legendColor('a'), b: legendColor('b'), c: legendColor('c') }).toEqual(before);
    // a remove takes b out of the chart; d enters and gets b's colour, the lowest free one
    act(() => {
      flush(store, {
        sub: OVERVIEW_TOP.id,
        channel: 'aggregates',
        upserts: minutes('d', 120),
        removes: minutes('b', 0).map((c) => c.key),
        top: ['c', 'a', 'd'],
      });
    });
    expect(legendColor('b')).toBeUndefined();
    expect(legendColor('d')).toBe(before.b);
    expect(legendColor('a')).toBe(before.a);
  });

  it('a remove takes a type out of the table too (within a second)', async () => {
    const store = seeded();
    renderWithProviders(<Overview />, { store });
    act(() => {
      flush(store, {
        sub: OVERVIEW_TOP.id,
        channel: 'aggregates',
        upserts: [],
        removes: minutes('b', 0).map((c) => c.key),
        top: ['a', 'c'],
      });
    });
    await vi.waitFor(() => expect(tableTypes()).toEqual(['a', 'c', OTHER_TYPE, TOTAL_TYPE]), { timeout: 2_000 });
    expect(store.getState().series.entities[`${OVERVIEW_TOP.id}:b`]).toBeUndefined();
  });
});

describe('ColorBook', () => {
  it('assigns the palette in order, keeps slots across rank changes, gives a returning type its slot back', () => {
    const book = new ColorBook();
    const first = book.assign(['a', 'b', 'c']);
    expect([...first.values()]).toEqual([PALETTE[0], PALETTE[1], PALETTE[2]]);
    expect(book.assign(['c', 'b', 'a']).get('a')).toBe(PALETTE[0]);
    const next = book.assign(['a', 'c', 'd']); // b left: d takes slot 1
    expect(next.get('d')).toBe(PALETTE[1]);
    expect(book.assign(['a', 'c', 'd', 'b']).get('b')).toBe(PALETTE[3]); // b's slot was taken: the next free one
    const away = book.assign(['a', 'c', 'b']); // d left, nobody took its slot
    expect(book.assign(['a', 'c', 'b', 'd']).get('d')).toBe(PALETTE[1]);
    expect(away.get('b')).toBe(PALETTE[3]);
  });
});

describe('useThrottled (the table order)', () => {
  it('[G41.table] a flood of order changes shows at most one change per second, and the newest wins', () => {
    vi.useFakeTimers();
    let order = ['a', 'b', 'c'];
    const seen: string[] = [];
    const { result, rerender } = renderHook(() => {
      const shown = useThrottled<readonly string[]>(order, 1_000, sameList);
      const s = shown.join();
      if (seen.at(-1) !== s) seen.push(s);
      return shown;
    });
    // 40 changes in 2 s (every 50 ms), alternating
    for (let i = 0; i < 40; i++) {
      order = i % 2 ? ['a', 'b', 'c'] : ['b', 'a', 'c'];
      rerender();
      act(() => {
        vi.advanceTimersByTime(50);
      });
    }
    act(() => {
      vi.advanceTimersByTime(1_000);
    });
    expect(seen.length - 1).toBeLessThanOrEqual(3); // the first at once, then at most one per second
    expect(result.current.join()).toBe(order.join());
  });
});

describe('FreshnessPanel', () => {
  it('shows the status endpoint and polls it every 10 s', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    let calls = 0;
    server.use(
      http.get(PATH_STATUS, () => {
        calls++;
        return HttpResponse.json({
          instance: 'gw-1',
          ready: true,
          draining: false,
          pipeline: 'live',
          watermark_ms: Date.now() - 4_000,
          last_probe_at: Date.now(),
          connections: 1,
          freshness: { p50_s: 0.9, p99_s: 2.4 },
        });
      }),
    );
    renderWithProviders(<FreshnessPanel />);
    expect(await screen.findByText('0.9 s')).toBeInTheDocument();
    expect(screen.getByText('2.4 s')).toBeInTheDocument();
    expect(calls).toBe(1);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
    });
    await vi.waitFor(() => expect(calls).toBe(2));
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
    });
    await vi.waitFor(() => expect(calls).toBe(3));
  });
});

describe('KPI cards', () => {
  it('closed minutes only, oldest first; the change is the newest against the average before it', async () => {
    const { closedValues, changeOf } = await import('./KpiCards');
    const M = 60_000;
    // three closed windows and one still open (dts inside the last window)
    expect(closedValues({ t: [0, M, 2 * M, 3 * M], v: [10, null, 30, 99], dts: 3 * M + 5_000 })).toEqual([
      10,
      null,
      30,
    ]);
    expect(changeOf([100, 100, 100, 110])).toBeCloseTo(0.1);
    expect(changeOf([100, 110])).toBeNull(); // not enough history
    expect(changeOf([100, 100, 100, null])).toBeNull();
  });
});

describe('What changed', () => {
  it('the last 5 closed minutes against the closed minutes before; biggest change first, either way', async () => {
    const { movers } = await import('./movers');
    const M = 60_000;
    const mk = (type: string, before: number, recent: number) => {
      const v = [...Array<number>(15).fill(before), ...Array<number>(5).fill(recent), 999]; // the last one is open
      return { type, t: v.map((_, i) => i * M), v, dts: 20 * M + 1 };
    };
    const out = movers([mk('a', 100, 110), mk('b', 100, 50), mk('c', 100, 100), undefined]);
    expect(out.map((m) => m.type)).toEqual(['b', 'a', 'c']);
    expect(out[0]!.change).toBeCloseTo(-0.5);
    expect(out[1]).toMatchObject({ recent: 110, base: 100 });
    // not enough history: left out
    expect(movers([{ type: 'x', t: [0, M], v: [1, 2], dts: 3 * M }])).toEqual([]);
  });
});
