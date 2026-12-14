import { Profiler, useMemo } from 'react';
import { act } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { PROTOCOL_VERSION, type ServerFrame, type WireCell } from '@eventpulse/realtime-protocol';
import type { Middleware } from '@reduxjs/toolkit';
import { setupStore } from '../../app/store';
import { useAppSelector } from '../../app/hooks';
import { renderWithProviders } from '../../test/utils';
import type {
  OpenRequest,
  OutgoingFrame,
  SubscribeSpec,
  Transport,
  TransportCallbacks,
} from '../../realtime/transport';
import type { TicketResult } from '../../realtime/connection';
import { framesFlushed, realtimeStarted, realtimeStopped, subscribed, unsubscribed } from './realtimeActions';
import { makeSelectSeriesColumns } from '../series/selectors';
import { useRealtimeSubscription } from './useRealtimeSubscription';

// The middleware on a real store, with fake rAF (16 ms), fake timers, a fake document and a transport the test plays
// the gateway for. The plan's rule: 400 frames per second in, at most 10 store updates per second out.

class Scripted implements Transport {
  static last: Scripted | null = null;
  static opened = 0;
  readonly kind = 'ws' as const;
  readonly bidirectional = true;
  cb!: TransportCallbacks;
  sent: OutgoingFrame[] = [];
  closed = false;
  open(_req: OpenRequest, cb: TransportCallbacks) {
    this.cb = cb;
    Scripted.last = this;
    Scripted.opened++;
  }
  send(f: OutgoingFrame) {
    this.sent.push(f);
  }
  close() {
    this.closed = true;
  }
}

const hello: ServerFrame = {
  type: 'hello',
  protocol: PROTOCOL_VERSION,
  session: 'S',
  boot: 'B',
  instance: 'gw-a',
  heartbeat_ms: 15_000,
  max_hz: 4,
  server_time: 0,
  limits: { max_subs: 20, max_types_per_sub: 50, max_frame_bytes: 4096, client_msg_rate: 20 },
};
const AGG: SubscribeSpec = { id: 'agg', channel: 'aggregates', metric: 'count', window: '1m', types: ['a', 'b'] };
const cell = (t: string, ws: number, v: number): WireCell => ({
  key: `${t}|${ws}`,
  t,
  ws,
  v,
  f: false,
  dts: Date.now(),
});

function fakeDoc() {
  const listeners = new Set<() => void>();
  return {
    visibilityState: 'visible' as DocumentVisibilityState,
    addEventListener: (_: string, fn: () => void) => void listeners.add(fn),
    removeEventListener: (_: string, fn: () => void) => void listeners.delete(fn),
    set(v: DocumentVisibilityState) {
      this.visibilityState = v;
      for (const fn of listeners) fn();
    },
    get listeners() {
      return listeners.size;
    },
  };
}

function setup(extra: { perMessage?: boolean } = {}) {
  const flushes: number[] = [];
  const counter: Middleware<object, unknown> = () => (next) => (action) => {
    if (framesFlushed.match(action)) flushes.push(Date.now());
    return next(action);
  };
  const doc = fakeDoc();
  const store = setupStore(undefined, {
    before: [counter],
    realtime: {
      transport: async () => () => new Scripted(),
      getTicket: async (): Promise<TicketResult> => ({ ok: true, ticket: 't' }),
      raf: (cb) => setTimeout(cb, 16) as unknown as number,
      caf: (id) => clearTimeout(id),
      doc: doc as unknown as Document,
      random: () => 0.5,
      ...extra,
    },
  });
  return { store, flushes, doc };
}

/** Open the connection and send the snapshot of `agg`; returns a function that pushes one update. */
async function connect(store: ReturnType<typeof setup>['store']) {
  store.dispatch(subscribed(AGG));
  store.dispatch(realtimeStarted());
  await vi.advanceTimersByTimeAsync(1);
  const t = Scripted.last!;
  t.cb.onFrame(hello);
  t.cb.onFrame({
    type: 'snapshot',
    sub: 'agg',
    seq: 1,
    ts: 0,
    window: '1m',
    metric: 'count',
    rate_hz: 0,
    data: [cell('a', 0, 0), cell('b', 0, 0)],
    truncated: false,
  });
  let seq = 1;
  let v = 0;
  return {
    t,
    push(type = 'a') {
      t.cb.onFrame({ type: 'update', sub: 'agg', seq: ++seq, ts: Date.now(), data: [cell(type, 0, ++v)] });
      return v;
    },
  };
}

beforeEach(() => {
  vi.useFakeTimers({ now: new Date('2026-12-13T10:00:00Z') });
  Scripted.last = null;
  Scripted.opened = 0;
});
afterEach(() => {
  vi.useRealTimers();
});

describe('realtime middleware', () => {
  it('[G41.flushes] 400 frames per second in: at most 10 framesFlushed per second, and the store has the latest value', async () => {
    const { store, flushes } = setup();
    const { push } = await connect(store);
    flushes.length = 0;
    let last = 0;
    for (let ms = 0; ms < 3_000; ms += 10) {
      for (let i = 0; i < 4; i++) last = push(); // 400 / s
      await vi.advanceTimersByTimeAsync(10);
    }
    await vi.advanceTimersByTimeAsync(200);
    expect(flushes.length).toBeGreaterThanOrEqual(20);
    expect(flushes.length).toBeLessThanOrEqual(31); // 10 / s over 3 s, plus the final flush
    for (let i = 1; i < flushes.length; i++) expect(flushes[i]! - flushes[i - 1]!).toBeGreaterThanOrEqual(100);
    expect(store.getState().series.entities['agg:a']!.v).toEqual([last]);
    store.dispatch(realtimeStopped());
  });

  it('?render=per-message (experiment mode): one framesFlushed per data frame, no batching', async () => {
    const { store, flushes } = setup({ perMessage: true });
    const { push } = await connect(store);
    await vi.advanceTimersByTimeAsync(200);
    flushes.length = 0;
    for (let i = 0; i < 50; i++) {
      push();
      await vi.advanceTimersByTimeAsync(2);
    }
    expect(flushes).toHaveLength(50); // the real mode would give 1
    store.dispatch(realtimeStopped());
  });

  it('[G41.hidden] hidden tab: no flushes and no clock ticks; showing it gives one flush with the latest values', async () => {
    const { store, flushes, doc } = setup();
    const { push } = await connect(store);
    await vi.advanceTimersByTimeAsync(200);
    const gatewayNow = store.getState().status.gatewayNow;
    doc.set('hidden');
    flushes.length = 0;
    let last = 0;
    for (let i = 0; i < 100; i++) {
      last = push();
      await vi.advanceTimersByTimeAsync(20);
    }
    expect(flushes).toEqual([]);
    expect(store.getState().status.gatewayNow).toBe(gatewayNow);
    doc.set('visible');
    expect(flushes).toHaveLength(1);
    expect(store.getState().series.entities['agg:a']!.v).toEqual([last]);
    store.dispatch(realtimeStopped());
  });

  it('connection state, status and clock reach the store; stop closes the transport and leaves no timers', async () => {
    const { store, doc } = setup();
    const { t } = await connect(store);
    expect(store.getState().connection).toMatchObject({ running: true, phase: 'open', instance: 'gw-a' });
    t.cb.onFrame({
      type: 'status',
      ts: Date.now(),
      server_time: Date.now() + 1_500,
      pipeline: 'stalled',
      watermark_ms: null,
      last_probe_at: null,
      last_record_at: null,
      gateway: { instance: 'gw-a', draining: false },
      freshness: null,
    });
    expect(store.getState().status.pipeline).toBe('stalled'); // at once, not with the next flush
    await vi.advanceTimersByTimeAsync(500);
    expect(store.getState().status.offsetMs).toBe(1_500);
    const lag = Date.now() + 1_500 - store.getState().status.gatewayNow; // as of the last 500 ms tick
    expect(lag).toBeGreaterThanOrEqual(0);
    expect(lag).toBeLessThan(500);

    store.dispatch(realtimeStopped());
    expect(t.closed).toBe(true);
    expect(vi.getTimerCount()).toBe(0);
    expect(doc.listeners).toBe(0);
    expect(store.getState().connection).toMatchObject({ running: false, phase: 'idle' });
    expect(store.getState().series.ids).toEqual([]);
  });

  it('subscriptions are ref-counted: the last user leaving unsubscribes and drops the data', async () => {
    const { store } = setup();
    const { t, push } = await connect(store);
    store.dispatch(subscribed(AGG)); // a second view, same spec
    expect(t.sent.filter((f) => f.type === 'subscribe')).toHaveLength(1);
    push();
    await vi.advanceTimersByTimeAsync(200);
    store.dispatch(unsubscribed({ id: 'agg' }));
    expect(t.sent.some((f) => f.type === 'unsubscribe')).toBe(false);
    expect(store.getState().series.ids).toHaveLength(2);
    store.dispatch(unsubscribed({ id: 'agg' }));
    expect(t.sent.at(-1)).toEqual({ type: 'unsubscribe', id: 'agg' });
    expect(store.getState().series.ids).toEqual([]);
    store.dispatch(realtimeStopped());
  });

  it('a start after a stop opens a new connection and subscribes what views still hold', async () => {
    const { store } = setup();
    await connect(store);
    store.dispatch(realtimeStopped());
    store.dispatch(realtimeStarted());
    await vi.advanceTimersByTimeAsync(1);
    expect(Scripted.opened).toBe(2);
    Scripted.last!.cb.onFrame(hello);
    expect(Scripted.last!.sent).toEqual([{ type: 'subscribe', ...AGG }]);
    store.dispatch(realtimeStopped());
  });
});

describe('no render per message', () => {
  it('[G41.commits] under a 400 frames/s flood, a subscribed chart commits at most ~10 times per second; an unrelated one not at all', async () => {
    const { store } = setup();
    const commits = { a: 0, b: 0 };
    function Series({ id }: { id: 'a' | 'b' }) {
      useRealtimeSubscription(AGG);
      const select = useMemo(makeSelectSeriesColumns, []);
      const cols = useAppSelector((s) => select(s, `agg:${id}`));
      return <span>{cols[1].join(',')}</span>;
    }
    const onRender = (id: string) => {
      commits[id as 'a' | 'b']++;
    };
    renderWithProviders(
      <>
        <Profiler id="a" onRender={onRender}>
          <Series id="a" />
        </Profiler>
        <Profiler id="b" onRender={onRender}>
          <Series id="b" />
        </Profiler>
      </>,
      { store },
    );
    let push!: () => number;
    await act(async () => {
      ({ push } = await connect(store));
      await vi.advanceTimersByTimeAsync(200);
    });
    const before = { ...commits };
    await act(async () => {
      for (let ms = 0; ms < 2_000; ms += 10) {
        for (let i = 0; i < 4; i++) push(); // only type "a" changes
        await vi.advanceTimersByTimeAsync(10);
      }
    });
    const a = commits.a - before.a;
    expect(a).toBeGreaterThan(10);
    expect(a).toBeLessThanOrEqual(21); // 800 frames in 2 s
    expect(commits.b - before.b).toBe(0);
    act(() => {
      store.dispatch(realtimeStopped());
    });
  });
});
