import type { Middleware } from '@reduxjs/toolkit';
import { framesFlushed } from '../realtime/realtimeActions';
import type { PerfMonitor } from './perfMonitor';

/**
 * First in the chain (perf builds only, `?perf=1`): every dispatch's type, and the time `next(action)` takes, which is
 * the reducers plus the store's subscribers (react-redux's notify). framesFlushed also brings its frames' receive
 * time, for the update-to-paint latency.
 */
export function createTimingMiddleware(monitor: PerfMonitor, now = () => performance.now()): Middleware {
  return () => (next) => (action) => {
    const t0 = now();
    const r = next(action);
    const ms = now() - t0;
    const type = (action as { type?: unknown }).type;
    if (typeof type === 'string')
      monitor.dispatched(type, ms, framesFlushed.match(action) ? action.payload.receivedAt : undefined);
    return r;
  };
}
