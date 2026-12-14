import type { Middleware } from '@reduxjs/toolkit';
import type { ServerFrame } from '@eventpulse/realtime-protocol';
import { RealtimeConnection, type TicketResult, type Timers } from '../../realtime/connection';
import type { SubscribeSpec, TransportFactory } from '../../realtime/transport';
import { WsTransport } from '../../realtime/ws';
import { SseTransport } from '../../realtime/sse';
import { FrameBuffer } from './frameBuffer';
import { ticketFetcher, type ThunkCapableDispatch } from './realtimeApi';
import {
  clockTicked,
  connectionChanged,
  framesFlushed,
  idleReceived,
  realtimeStarted,
  realtimeStopped,
  statusReceived,
  subscribed,
  subscriptionEnded,
  tenantUnwatched,
  tenantWatched,
  unsubscribed,
  watchedStateChanged,
  type FlushPayload,
} from './realtimeActions';

/** What a watched tenant's connection subscribes to: its usage, nothing else (protocol §4.7). */
export const WATCHED_USAGE: SubscribeSpec = { id: 'usage', channel: 'usage' };

// The realtime middleware (dashboard plan step 2): the only owner of the connection core. The Redux style guide's
// place for a persistent connection: side effects in middleware, never in reducers or components.
//
//   realtime/start        create the core, subscribe everything views asked for, start the flush loop and clock
//   realtime/subscribe    ref-counted per id: the first user subscribes, the last one leaving unsubscribes
//   core onState          dispatched at once (rare)
//   core onFrame          status / idle: dispatched at once (low rate); data: into the FrameBuffer, no dispatch
//   requestAnimationFrame one framesFlushed when >= 100 ms passed and something is pending (<= 10 dispatches / s)
//   every 500 ms          clock/ticked, so data age grows without frames
//   tab hidden            no flushes, no ticks (no render work); the socket stays and the buffer conflates.
//                         On show: one catch-up flush.
//   realtime/tenantWatched one more connection, for a watched tenant (Demo view, step 6): a ticket is tenant-scoped,
//                         so each key has its own. Usage channel only; its frames flush with the others, tagged with
//                         the tenant's label. Keys stay in tenantKeys; actions carry labels.

export interface RealtimeMiddlewareOptions {
  /** the transport factory, resolved once per start (the mock gateway is loaded lazily) */
  transport?: () => Promise<TransportFactory>;
  /** tests: the ticket source (default: the issueTicket mutation through this store) */
  getTicket?: () => Promise<TicketResult>;
  raf?: (cb: () => void) => number;
  caf?: (id: number) => void;
  now?: () => number;
  timers?: Timers;
  random?: () => number;
  doc?: Pick<Document, 'visibilityState' | 'addEventListener' | 'removeEventListener'>;
  /** least time between two flushes (100 ms = at most 10 per second) */
  flushMinMs?: number;
  tickMs?: number;
  /**
   * `?render=per-message` (dev and perf builds; experiments U8 and U1's "before"): one framesFlushed per data frame,
   * at once, breaking the at-most-10-per-second rule on purpose.
   */
  perMessage?: boolean;
}

/** WebSocket by default; `?transport=sse` for SSE; the in-page mock gateway in mock mode (and in tests). */
export async function defaultTransport(): Promise<TransportFactory> {
  if (import.meta.env.MODE === 'mock' || import.meta.env.MODE === 'test') {
    return (await import('../../realtime/mock')).sharedMockGateway().transport;
  }
  const sse = new URLSearchParams(window.location.search).get('transport') === 'sse';
  return sse ? () => new SseTransport() : () => new WsTransport();
}

/**
 * Raw frames and flushes, for #/debug and the perf counters only. Nothing here reaches Redux; listeners cost nothing
 * when there are none.
 */
export const realtimeTap = {
  frames: new Set<(f: ServerFrame, at: number) => void>(),
  flushes: new Set<(framesIn: number) => void>(),
  onFrame(fn: (f: ServerFrame, at: number) => void) {
    this.frames.add(fn);
    return () => void this.frames.delete(fn);
  },
  onFlush(fn: (framesIn: number) => void) {
    this.flushes.add(fn);
    return () => void this.flushes.delete(fn);
  },
};

const browserTimers: Timers = {
  setTimeout: (fn, ms) => setTimeout(fn, ms),
  clearTimeout: (id) => clearTimeout(id as ReturnType<typeof setTimeout>),
  setInterval: (fn, ms) => setInterval(fn, ms),
  clearInterval: (id) => clearInterval(id as ReturnType<typeof setInterval>),
};

// eslint-disable-next-line @typescript-eslint/no-empty-object-type -- no dispatch extension, any state
export function createRealtimeMiddleware(o: RealtimeMiddlewareOptions = {}): Middleware<{}, unknown> {
  const transport = o.transport ?? defaultTransport;
  const raf = o.raf ?? ((cb: () => void) => requestAnimationFrame(cb));
  const caf = o.caf ?? ((id: number) => cancelAnimationFrame(id));
  const now = o.now ?? (() => Date.now());
  const timers = o.timers ?? browserTimers;
  const flushMinMs = o.flushMinMs ?? 100;
  const tickMs = o.tickMs ?? 500;

  return (store) => {
    const dispatch = store.dispatch as ThunkCapableDispatch;
    const doc = o.doc ?? (typeof document !== 'undefined' ? document : undefined);
    /** subscriptions views asked for, with how many views use each */
    const subs = new Map<string, { spec: SubscribeSpec; users: number }>();
    const buffer = new FrameBuffer((sub) => subs.get(sub)?.spec.channel);
    let conn: RealtimeConnection | null = null;
    /** bumped on every start / stop: callbacks of an older connection are ignored */
    let generation = 0;
    let running = false;
    let rafId: number | null = null;
    let tickTimer: unknown;
    let lastFlush = -Infinity;

    /** watched tenants (label -> its connection and buffer); kept while stopped, connected while running */
    const watched = new Map<string, { conn: RealtimeConnection | null; buffer: FrameBuffer; gen: number }>();

    const visible = () => !doc || doc.visibilityState !== 'hidden';
    const pending = () => {
      if (buffer.size > 0) return true;
      for (const w of watched.values()) if (w.buffer.size > 0) return true;
      return false;
    };

    const flush = () => {
      lastFlush = now();
      let framesIn = buffer.framesIn;
      const out: FlushPayload = buffer.drain();
      for (const [label, w] of watched) {
        if (w.buffer.size === 0) continue;
        framesIn += w.buffer.framesIn;
        const p = w.buffer.drain();
        out.receivedAt = Math.max(out.receivedAt, p.receivedAt);
        for (const b of p.batches) out.batches.push({ ...b, tenant: label });
      }
      dispatch(framesFlushed(out));
      for (const fn of realtimeTap.flushes) fn(framesIn);
    };

    const loop = () => {
      rafId = raf(loop);
      if (pending() && now() - lastFlush >= flushMinMs) flush();
    };

    /** a watched tenant's connection, on the transport the main one uses */
    const connectWatched = (label: string, factory: TransportFactory) => {
      const w = watched.get(label);
      if (!w || w.conn) return;
      const gen = w.gen;
      const live = () => watched.get(label) === w && w.gen === gen;
      const c = new RealtimeConnection({
        transport: factory,
        getTicket: o.getTicket ?? ticketFetcher(dispatch, label),
        timers,
        now,
        ...(o.random ? { random: o.random } : {}),
        sink: {
          onState: (st) => {
            if (live())
              dispatch(
                watchedStateChanged({
                  label,
                  phase: st.phase,
                  ...(st.stopReason ? { stopReason: st.stopReason } : {}),
                }),
              );
          },
          onFrame: (f, at) => {
            if (live()) w.buffer.add(f, at); // status / idle of a watched tenant: not shown
          },
          onResyncing: (sub, on) => {
            if (live()) w.buffer.setResyncing(sub, on);
          },
        },
      });
      w.conn = c;
      c.subscribe(WATCHED_USAGE);
      c.start();
    };
    let factoryP: Promise<TransportFactory> | null = null;
    const startWatched = (label: string) => {
      const gen = generation;
      void factoryP?.then((f) => {
        if (gen === generation && running) connectWatched(label, f);
      });
    };
    const stopWatched = (label: string) => {
      const w = watched.get(label);
      if (!w) return;
      w.gen++;
      w.conn?.stop();
      w.conn = null;
      w.buffer.drain();
    };

    const tick = () => {
      if (!conn || !visible()) return;
      dispatch(
        clockTicked({
          gatewayNow: conn.gatewayNow(),
          offsetMs: conn.clock.offset,
          sinceLastFrameMs: conn.sinceLastFrameMs(),
        }),
      );
    };

    const startLoop = () => {
      if (rafId === null && running && visible()) rafId = raf(loop);
    };
    const stopLoop = () => {
      if (rafId !== null) caf(rafId);
      rafId = null;
    };

    const onVisibility = () => {
      if (!running) return;
      if (visible()) {
        if (buffer.size > 0) flush(); // the one catch-up commit
        tick();
        startLoop();
      } else stopLoop();
    };

    const start = () => {
      if (running) return;
      running = true;
      const gen = ++generation;
      doc?.addEventListener('visibilitychange', onVisibility);
      tickTimer = timers.setInterval(tick, tickMs);
      startLoop();
      factoryP = transport();
      for (const label of watched.keys()) startWatched(label);
      void factoryP.then((factory) => {
        if (gen !== generation) return; // stopped while the transport loaded
        const c = new RealtimeConnection({
          transport: factory,
          getTicket: o.getTicket ?? ticketFetcher(dispatch),
          timers,
          now,
          ...(o.random ? { random: o.random } : {}),
          sink: {
            onState: (s) => {
              if (gen === generation)
                dispatch(connectionChanged({ ...s, ...(s.lastClose ? { lastClose: { ...s.lastClose } } : {}) }));
            },
            onFrame: (f, at) => {
              if (gen !== generation) return;
              for (const fn of realtimeTap.frames) fn(f, at);
              if (f.type === 'status') dispatch(statusReceived({ frame: f, receivedAt: at }));
              else if (f.type === 'idle') dispatch(idleReceived(f));
              else {
                buffer.add(f, at);
                if (o.perMessage && visible()) flush();
              }
            },
            onResyncing: (sub, on) => {
              if (gen === generation) buffer.setResyncing(sub, on);
            },
          },
        });
        conn = c;
        for (const { spec } of subs.values()) c.subscribe(spec);
        c.start();
      });
    };

    const stop = () => {
      if (!running) return;
      running = false;
      generation++; // first, so the core's own "idle" state on stop is not dispatched
      conn?.stop();
      conn = null;
      for (const label of watched.keys()) stopWatched(label);
      factoryP = null;
      stopLoop();
      timers.clearInterval(tickTimer);
      doc?.removeEventListener('visibilitychange', onVisibility);
      buffer.drain(); // pending frames belong to the closed connection
    };

    return (next) => (action) => {
      if (realtimeStarted.match(action)) {
        const r = next(action);
        start();
        return r;
      }
      if (realtimeStopped.match(action)) {
        stop();
        return next(action); // the slices reset after the connection is gone
      }
      if (tenantWatched.match(action)) {
        const { label } = action.payload;
        if (!watched.has(label)) {
          watched.set(label, {
            conn: null,
            buffer: new FrameBuffer((sub) => (sub === WATCHED_USAGE.id ? 'usage' : undefined)),
            gen: 0,
          });
          if (running) startWatched(label);
        }
        return next(action);
      }
      if (tenantUnwatched.match(action)) {
        stopWatched(action.payload.label);
        watched.delete(action.payload.label);
        return next(action); // the slices drop the tenant's data
      }
      if (subscribed.match(action)) {
        const spec = action.payload;
        const cur = subs.get(spec.id);
        subs.set(spec.id, { spec, users: (cur?.users ?? 0) + 1 });
        conn?.subscribe(spec); // a no-op when the spec is unchanged
        return next(action);
      }
      if (unsubscribed.match(action)) {
        const r = next(action);
        const cur = subs.get(action.payload.id);
        if (!cur) return r;
        if (cur.users > 1) {
          cur.users--;
          return r;
        }
        subs.delete(action.payload.id);
        conn?.unsubscribe(action.payload.id);
        buffer.drop(action.payload.id);
        dispatch(subscriptionEnded({ id: action.payload.id }));
        return r;
      }
      return next(action);
    };
  };
}
