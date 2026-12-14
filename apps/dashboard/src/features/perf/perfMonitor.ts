import { percentile, round } from './stats';

// The browser's performance counters (dashboard plan step 7, S9-F9). Plain class, every clock and browser API
// injected, so it is unit-tested with a fake rAF and a fake PerformanceObserver. Rolling windows of `windowMs`
// (10 s): figures describe the last 10 s, totals the whole run.
//
//   frames       rAF deltas: frame rate p50 and p5 (from the delta's p50 and p95), frames over 20 ms per second
//   long tasks   PerformanceObserver('longtask'): count and total duration, in the window and since start
//   heap         performance.memory.usedJSHeapSize where Chromium has it; measureUserAgentSpecificMemory every 30 s
//                when the page is cross-origin isolated (otherwise the API is not there)
//   commits      React commits per second and their duration (<Profiler> at the root)
//   redux        dispatches per second by type, and reducer + notify time per framesFlushed (timing middleware)
//   latency      update to paint: a flushed frame's receive time to the first animation frame after the commit
//                that drew it
//   data age     what the Overview's "All types" badge says, from the store

export interface PerfSnapshot {
  /** wall clock ms of the snapshot */
  at: number;
  windowS: number;
  fps: { p50: number | null; p5: number | null; slowFramesPerS: number | null };
  longTasks: { inWindow: number; inWindowMs: number; total: number; totalMs: number; maxMs: number };
  heap: { usedMB: number | null; uaMB: number | null };
  commits: { perS: number; p50Ms: number | null; p95Ms: number | null };
  redux: {
    dispatchesPerS: number;
    byType: Record<string, number>;
    flushP50Ms: number | null;
    flushP95Ms: number | null;
  };
  latency: { p50Ms: number | null; p95Ms: number | null };
  dataAgeS: number | null;
  modes: { perMessage: boolean; uncapped: boolean };
}

interface LongTaskEntry {
  startTime: number;
  duration: number;
}
type ObserverCtor = new (cb: (list: { getEntries(): LongTaskEntry[] }) => void) => {
  observe(o: { type: string; buffered?: boolean }): void;
  disconnect(): void;
};

export interface PerfMonitorDeps {
  raf: (cb: (t: number) => void) => number;
  caf: (id: number) => void;
  /** monotonic ms (performance.now) */
  now: () => number;
  /** wall clock ms (Date.now): frames are received on this clock */
  wallNow: () => number;
  Observer?: ObserverCtor | undefined;
  /** used JS heap in bytes, or null */
  heapBytes?: () => number | null;
  /** performance.measureUserAgentSpecificMemory, when the page may use it */
  uaMemory?: (() => Promise<{ bytes: number }>) | undefined;
  dataAgeS?: () => number | null;
  windowMs?: number;
  modes?: { perMessage: boolean; uncapped: boolean };
}

const UA_MEMORY_EVERY_MS = 30_000;
const SLOW_FRAME_MS = 20;

export class PerfMonitor {
  private readonly d: Required<Omit<PerfMonitorDeps, 'Observer' | 'uaMemory' | 'heapBytes' | 'dataAgeS'>> &
    Pick<PerfMonitorDeps, 'Observer' | 'uaMemory' | 'heapBytes' | 'dataAgeS'>;
  /** [time, delta] of each animation frame */
  private frames: [number, number][] = [];
  private lastFrame: number | null = null;
  private rafId: number | null = null;
  private long: LongTaskEntry[] = [];
  private longTotal = 0;
  private longTotalMs = 0;
  private longMaxMs = 0;
  private observer: InstanceType<ObserverCtor> | null = null;
  private commitsAt: [number, number][] = [];
  private dispatches: [number, string][] = [];
  private flushes: [number, number][] = [];
  private latencies: [number, number][] = [];
  /** the oldest flushed frame not yet drawn (wall ms) */
  private pendingReceivedAt: number | null = null;
  private uaMB: number | null = null;
  private lastUa = -Infinity;

  constructor(deps: PerfMonitorDeps) {
    this.d = {
      windowMs: 10_000,
      modes: { perMessage: false, uncapped: false },
      ...deps,
    } as typeof this.d;
  }

  start(): void {
    if (this.rafId !== null) return;
    const loop = (t: number) => {
      if (this.lastFrame !== null) this.frames.push([t, t - this.lastFrame]);
      this.lastFrame = t;
      this.prune(t);
      this.rafId = this.d.raf(loop);
    };
    this.rafId = this.d.raf(loop);
    if (this.d.Observer) {
      try {
        this.observer = new this.d.Observer((list) => {
          for (const e of list.getEntries()) {
            this.long.push({ startTime: e.startTime, duration: e.duration });
            this.longTotal++;
            this.longTotalMs += e.duration;
            this.longMaxMs = Math.max(this.longMaxMs, e.duration);
          }
        });
        this.observer.observe({ type: 'longtask', buffered: true });
      } catch {
        this.observer = null; // no longtask support (Firefox, Safari): the figure stays 0, the overlay says n/a
      }
    }
  }

  stop(): void {
    if (this.rafId !== null) this.d.caf(this.rafId);
    this.rafId = null;
    this.lastFrame = null;
    this.observer?.disconnect();
    this.observer = null;
  }

  /**
   * The tab was hidden (no animation frames) and is shown again: the next delta would span the hidden time, which is
   * not a slow frame. Called on visibilitychange.
   */
  resetFrameClock(): void {
    this.lastFrame = null;
  }

  get observesLongTasks(): boolean {
    return this.observer !== null;
  }

  /** A React commit (Profiler onRender at the root). Its first animation frame closes the pending latency. */
  commit(actualMs: number): void {
    const t = this.d.now();
    this.commitsAt.push([t, actualMs]);
    const received = this.pendingReceivedAt;
    if (received === null) return;
    this.pendingReceivedAt = null;
    this.d.raf(() => this.latencies.push([this.d.now(), this.d.wallNow() - received]));
  }

  /** A dispatched action and the time the reducers and subscribers took; `receivedAt` for framesFlushed. */
  dispatched(type: string, ms: number, receivedAt?: number): void {
    const t = this.d.now();
    this.dispatches.push([t, type]);
    if (receivedAt !== undefined) {
      this.flushes.push([t, ms]);
      if (receivedAt > 0 && this.pendingReceivedAt === null) this.pendingReceivedAt = receivedAt;
    }
  }

  snapshot(): PerfSnapshot {
    const t = this.d.now();
    this.prune(t);
    const winS = this.d.windowMs / 1000;
    const deltas = this.frames.map(([, dt]) => dt);
    const p50dt = percentile(deltas, 50);
    const p95dt = percentile(deltas, 95);
    const byType: Record<string, number> = {};
    for (const [, type] of this.dispatches) byType[type] = round((byType[type] ?? 0) + 1 / winS, 2)!;
    const commitMs = this.commitsAt.map(([, ms]) => ms);
    const flushMs = this.flushes.map(([, ms]) => ms);
    const lat = this.latencies.map(([, ms]) => ms);
    const heap = this.d.heapBytes?.() ?? null;
    this.sampleUa(t);
    return {
      at: this.d.wallNow(),
      windowS: winS,
      fps: {
        p50: p50dt ? round(1000 / p50dt) : null,
        p5: p95dt ? round(1000 / p95dt) : null,
        slowFramesPerS: this.frames.length ? round(deltas.filter((x) => x > SLOW_FRAME_MS).length / winS) : null,
      },
      longTasks: {
        inWindow: this.long.length,
        inWindowMs: round(this.long.reduce((n, e) => n + e.duration, 0))!,
        total: this.longTotal,
        totalMs: round(this.longTotalMs)!,
        maxMs: round(this.longMaxMs)!,
      },
      heap: { usedMB: heap === null ? null : round(heap / 2 ** 20), uaMB: this.uaMB },
      commits: {
        perS: round(this.commitsAt.length / winS)!,
        p50Ms: round(percentile(commitMs, 50), 2),
        p95Ms: round(percentile(commitMs, 95), 2),
      },
      redux: {
        dispatchesPerS: round(this.dispatches.length / winS)!,
        byType,
        flushP50Ms: round(percentile(flushMs, 50), 2),
        flushP95Ms: round(percentile(flushMs, 95), 2),
      },
      latency: { p50Ms: round(percentile(lat, 50)), p95Ms: round(percentile(lat, 95)) },
      dataAgeS: this.d.dataAgeS?.() ?? null,
      modes: { ...this.d.modes },
    };
  }

  private prune(t: number): void {
    const from = t - this.d.windowMs;
    const cut = <T extends [number, unknown]>(xs: T[]) => {
      let i = 0;
      while (i < xs.length && xs[i]![0] < from) i++;
      if (i) xs.splice(0, i);
    };
    cut(this.frames);
    cut(this.commitsAt);
    cut(this.dispatches);
    cut(this.flushes);
    cut(this.latencies);
    let i = 0;
    while (i < this.long.length && this.long[i]!.startTime < from) i++;
    if (i) this.long.splice(0, i);
  }

  private sampleUa(t: number): void {
    if (!this.d.uaMemory || t - this.lastUa < UA_MEMORY_EVERY_MS) return;
    this.lastUa = t;
    void this.d
      .uaMemory()
      .then((r) => {
        this.uaMB = round(r.bytes / 2 ** 20);
      })
      .catch(() => {
        this.uaMB = null;
      });
  }
}
