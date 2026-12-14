import { dataAgeS } from '@eventpulse/realtime-protocol';
import type { RootState } from '../../app/store';
import { OVERVIEW_TOTAL } from '../overview/specs';
import { PerfMonitor } from './perfMonitor';
import type { PerfFlags } from './perfFlags';
import { createTimingMiddleware } from './timingMiddleware';

// Starts the counters in the browser and publishes them as `window.__ep_perf` (a getter: every read is a fresh
// snapshot, plain JSON), which e2e/perf.spec.ts and soak.spec.ts read once a second.

declare global {
  interface Window {
    __ep_perf?: unknown;
  }
}

type MemoryPerformance = Performance & {
  memory?: { usedJSHeapSize: number };
  measureUserAgentSpecificMemory?: () => Promise<{ bytes: number }>;
};

export function installPerf(flags: PerfFlags) {
  let getState: (() => RootState) | null = null;
  const perf = performance as MemoryPerformance;
  const monitor = new PerfMonitor({
    raf: (cb) => requestAnimationFrame(cb),
    caf: (id) => cancelAnimationFrame(id),
    now: () => performance.now(),
    wallNow: () => Date.now(),
    Observer:
      typeof PerformanceObserver !== 'undefined' && PerformanceObserver.supportedEntryTypes?.includes('longtask')
        ? (PerformanceObserver as unknown as ConstructorParameters<typeof PerfMonitor>[0]['Observer'])
        : undefined,
    heapBytes: () => perf.memory?.usedJSHeapSize ?? null,
    uaMemory:
      window.crossOriginIsolated && perf.measureUserAgentSpecificMemory
        ? () => perf.measureUserAgentSpecificMemory!()
        : undefined,
    // the Overview's "All types" age: the same number its badge shows
    dataAgeS: () => {
      const s = getState?.();
      const dts = s?.series.subs[OVERVIEW_TOTAL.id]?.dts;
      return s && dts && s.status.gatewayNow ? Math.round(dataAgeS(s.status.gatewayNow, dts) * 10) / 10 : null;
    },
    modes: { perMessage: flags.perMessage, uncapped: flags.uncapped },
  });
  monitor.start();
  document.addEventListener('visibilitychange', () => monitor.resetFrameClock());
  Object.defineProperty(window, '__ep_perf', { configurable: true, get: () => monitor.snapshot() });
  return {
    monitor,
    middleware: createTimingMiddleware(monitor),
    /** the store, once it exists (the middleware is created before it) */
    attach: (get: () => RootState) => {
      getState = get;
    },
  };
}
