import { describe, expect, it } from 'vitest';
import { configureStore } from '@reduxjs/toolkit';
import { framesFlushed } from '../realtime/realtimeActions';
import { SERIES_CAP, pushCapped, setSeriesCap } from '../series/seriesSlice';
import { BUDGET, judgeHeap, judgeRun } from './budget';
import { perfFlags } from './perfFlags';
import { PerfMonitor, type PerfMonitorDeps, type PerfSnapshot } from './perfMonitor';
import { linearSlope, percentile } from './stats';
import { createTimingMiddleware } from './timingMiddleware';

// The counters with a fake clock, a fake rAF (the test plays the browser's frames) and a fake PerformanceObserver.

function fakes(extra: Partial<PerfMonitorDeps> = {}) {
  let t = 0;
  let wall = 1_000_000;
  let next = 1;
  const frames = new Map<number, (t: number) => void>();
  let observerCb: ((l: { getEntries(): { startTime: number; duration: number }[] }) => void) | null = null;
  const observed: string[] = [];
  class FakeObserver {
    constructor(cb: NonNullable<typeof observerCb>) {
      observerCb = cb;
    }
    observe(o: { type: string }) {
      observed.push(o.type);
    }
    disconnect() {
      observerCb = null;
    }
  }
  const monitor = new PerfMonitor({
    raf: (cb) => {
      frames.set(next, cb);
      return next++;
    },
    caf: (id) => void frames.delete(id),
    now: () => t,
    wallNow: () => wall,
    Observer: FakeObserver,
    windowMs: 10_000,
    ...extra,
  });
  return {
    monitor,
    observed,
    /** run `n` animation frames `dt` ms apart */
    frames(n: number, dt: number) {
      for (let i = 0; i < n; i++) {
        t += dt;
        wall += dt;
        const due = [...frames.entries()];
        frames.clear();
        for (const [, cb] of due) cb(t);
      }
    },
    advance(ms: number) {
      t += ms;
      wall += ms;
    },
    longTask(duration: number) {
      observerCb?.({ getEntries: () => [{ startTime: t, duration }] });
    },
    get pendingFrames() {
      return frames.size;
    },
    get observing() {
      return observerCb !== null;
    },
    get wall() {
      return wall;
    },
  };
}

describe('PerfMonitor', () => {
  it('frame rate from rAF deltas: p50, p5 and frames over 20 ms per second', () => {
    const f = fakes();
    f.monitor.start();
    f.frames(1, 16); // the first frame sets the baseline
    f.frames(570, 1000 / 60); // 9.5 s at 60 fps
    f.frames(10, 50); // 10 janky frames, 0.5 s
    const s = f.monitor.snapshot();
    expect(s.fps.p50).toBe(60);
    expect(s.fps.p5).toBe(60); // 10 slow frames of 580 are under 5 %
    expect(s.fps.slowFramesPerS).toBe(1); // 10 in 10 s
    f.frames(40, 50); // now 50 of the window's frames are slow, past the 5 % line
    expect(f.monitor.snapshot().fps.p5).toBe(20);
  });

  it('a hidden tab is not a slow frame: the frame clock restarts when it is shown', () => {
    const f = fakes();
    f.monitor.start();
    f.frames(100, 1000 / 60);
    f.advance(5_000); // hidden: no frames
    f.monitor.resetFrameClock();
    f.frames(100, 1000 / 60);
    expect(f.monitor.snapshot().fps.slowFramesPerS).toBe(0);
  });

  it('the window rolls: figures describe the last 10 s only', () => {
    const f = fakes();
    f.monitor.start();
    f.frames(100, 50); // 5 s at 20 fps
    f.frames(700, 1000 / 60); // 11.7 s at 60 fps
    expect(f.monitor.snapshot().fps).toEqual({ p50: 60, p5: 60, slowFramesPerS: 0 });
  });

  it('long tasks from the observer: in the window and in all; stop disconnects and cancels the frame loop', () => {
    const f = fakes();
    f.monitor.start();
    expect(f.observed).toEqual(['longtask']);
    expect(f.monitor.observesLongTasks).toBe(true);
    f.longTask(80);
    f.advance(11_000);
    f.longTask(120);
    f.longTask(60);
    expect(f.monitor.snapshot().longTasks).toEqual({
      inWindow: 2,
      inWindowMs: 180,
      total: 3,
      totalMs: 260,
      maxMs: 120,
    });
    f.monitor.stop();
    expect(f.observing).toBe(false);
    expect(f.pendingFrames).toBe(0);
  });

  it('no longtask support: the observer throws, the figure stays 0', () => {
    class Throws {
      observe() {
        throw new Error('unsupported');
      }
      disconnect() {}
    }
    const f = fakes({ Observer: Throws });
    f.monitor.start();
    expect(f.monitor.observesLongTasks).toBe(false);
    expect(f.monitor.snapshot().longTasks.total).toBe(0);
  });

  it('heap in MB where the browser has it, null where not', () => {
    expect(fakes({ heapBytes: () => 42 * 2 ** 20 }).monitor.snapshot().heap.usedMB).toBe(42);
    expect(fakes().monitor.snapshot().heap.usedMB).toBeNull();
  });

  it('React commits per second and their duration', () => {
    const f = fakes();
    for (let i = 0; i < 40; i++) {
      f.monitor.commit(i < 37 ? 1 : 9); // 3 slow of 40: past the 5 % line
      f.advance(250);
    }
    const s = f.monitor.snapshot();
    expect(s.commits.perS).toBe(4);
    expect(s.commits.p50Ms).toBe(1);
    expect(s.commits.p95Ms).toBe(9);
  });

  it('dispatches by type, flush cost, and update-to-paint latency from receive time to the frame after the commit', () => {
    const f = fakes();
    f.monitor.start();
    for (let i = 0; i < 10; i++) {
      const received = f.wall - 30; // the frame arrived 30 ms before the flush
      f.monitor.dispatched('realtime/framesFlushed', 2, received);
      f.monitor.dispatched('status/tick', 0.1);
      f.advance(10);
      f.monitor.commit(1.5); // 10 ms after the flush
      f.frames(1, 6); // and painted 6 ms later
      f.advance(984);
    }
    const s = f.monitor.snapshot();
    expect(s.redux.dispatchesPerS).toBe(2);
    expect(s.redux.byType).toEqual({ 'realtime/framesFlushed': 1, 'status/tick': 1 });
    expect(s.redux.flushP50Ms).toBe(2);
    expect(s.latency.p50Ms).toBe(46); // 30 + 10 + 6
  });

  it('a commit with no flushed frame pending records no latency', () => {
    const f = fakes();
    f.monitor.start();
    f.monitor.commit(1);
    f.frames(2, 16);
    expect(f.monitor.snapshot().latency.p50Ms).toBeNull();
  });

  it('measureUserAgentSpecificMemory at most every 30 s', async () => {
    let calls = 0;
    const f = fakes({ uaMemory: async () => (calls++, { bytes: 64 * 2 ** 20 }) });
    f.monitor.snapshot();
    await Promise.resolve();
    expect(f.monitor.snapshot().heap.uaMB).toBe(64);
    f.advance(10_000);
    f.monitor.snapshot();
    expect(calls).toBe(1);
    f.advance(21_000);
    f.monitor.snapshot();
    expect(calls).toBe(2);
  });

  it('the snapshot is plain JSON (what Playwright reads)', () => {
    const f = fakes({ dataAgeS: () => 0.7, modes: { perMessage: true, uncapped: false } });
    f.monitor.start();
    f.frames(20, 16);
    const s = f.monitor.snapshot();
    expect(JSON.parse(JSON.stringify(s))).toEqual(s);
    expect(s.dataAgeS).toBe(0.7);
    expect(s.modes).toEqual({ perMessage: true, uncapped: false });
  });
});

describe('timing middleware', () => {
  it('times next(action) and passes framesFlushed receive times', () => {
    const f = fakes();
    let clock = 0;
    const store = configureStore({
      reducer: (s: number = 0) => {
        clock += 3; // the reducer takes 3 ms
        return s + 1;
      },
      middleware: (gdm) => gdm({ serializableCheck: false }).prepend(createTimingMiddleware(f.monitor, () => clock)),
    });
    store.dispatch(framesFlushed({ batches: [], receivedAt: f.wall - 20 }));
    store.dispatch({ type: 'other' });
    const s = f.monitor.snapshot();
    expect(s.redux.flushP50Ms).toBe(3);
    expect(s.redux.byType).toEqual({ 'realtime/framesFlushed': 0.1, other: 0.1 });
  });
});

describe('perf flags', () => {
  it('reads the URL in perf-capable builds only', () => {
    expect(perfFlags('?perf=1&render=per-message&cap=0', true)).toEqual({
      perf: true,
      perMessage: true,
      uncapped: true,
    });
    expect(perfFlags('?perf=1&render=per-message&cap=0', false)).toEqual({
      perf: false,
      perMessage: false,
      uncapped: false,
    });
    expect(perfFlags('?perf=0&cap=600', true)).toEqual({ perf: false, perMessage: false, uncapped: false });
  });

  it('?cap=0: series are never trimmed', () => {
    const s = { t: [] as number[], v: [] as (number | null)[] };
    setSeriesCap(Number.POSITIVE_INFINITY);
    try {
      for (let i = 0; i < SERIES_CAP + 50; i++) pushCapped(s, i, i);
      expect(s.t).toHaveLength(SERIES_CAP + 50);
    } finally {
      setSeriesCap(SERIES_CAP);
    }
    pushCapped(s, 10_000, 1);
    expect(s.t).toHaveLength(SERIES_CAP);
  });
});

describe('budget', () => {
  const snap = (
    i: number,
    o: { fps?: number; age?: number; long?: number; longMax?: number; flushes?: number } = {},
  ): PerfSnapshot => ({
    at: 1_000_000 + i * 1000,
    windowS: 10,
    fps: { p50: o.fps ?? 60, p5: (o.fps ?? 60) - 5, slowFramesPerS: 0 },
    longTasks: { inWindow: 0, inWindowMs: 0, total: o.long ?? 0, totalMs: 0, maxMs: o.longMax ?? 0 },
    heap: { usedMB: 40, uaMB: null },
    commits: { perS: 4, p50Ms: 1, p95Ms: 2 },
    redux: { dispatchesPerS: 8, byType: { 'realtime/framesFlushed': o.flushes ?? 4 }, flushP50Ms: 0.5, flushP95Ms: 1 },
    latency: { p50Ms: 40, p95Ms: 80 },
    dataAgeS: o.age ?? 0.6,
    modes: { perMessage: false, uncapped: false },
  });
  const run = (n: number, f: (i: number) => Parameters<typeof snap>[1] = () => ({})) =>
    Array.from({ length: n }, (_, i) => snap(i, f(i)));

  it('a smooth minute passes', () => {
    const v = judgeRun(run(60));
    expect(v).toMatchObject({ ok: true, failures: [] });
    expect(v.summary).toMatchObject({ samples: 60, seconds: 59, fpsP50: 60, fpsP5Worst: 55, dataAgeP95S: 0.6 });
  });

  it('fails on frame rate, long tasks, a long long task and data age', () => {
    expect(judgeRun(run(60, () => ({ fps: 50 }))).failures).toEqual([`frame rate p50 50 < ${BUDGET.fpsP50Min}`]);
    expect(judgeRun(run(60, (i) => ({ long: i }))).failures[0]).toMatch(/long tasks per minute/);
    expect(judgeRun(run(60, () => ({ longMax: 400 }))).failures).toEqual(['a long task of 400 ms > 250 ms']);
    expect(judgeRun(run(60, (i) => ({ age: i < 50 ? 1 : 9 }))).failures[0]).toMatch(/data age p95 9 s/);
    expect(judgeRun(run(3)).failures).toContain('only 3 samples');
    expect(judgeRun(run(60, (i) => ({ flushes: i === 30 ? 12 : 4 }))).failures).toEqual([
      '12 store flushes a second > 10',
    ]);
  });

  it('heap: a flat hour passes, a steady climb fails; the warm-up is left out', () => {
    const flat = Array.from({ length: 120 }, (_, i) => ({
      t: i * 30_000,
      mb: i < 10 ? 20 + i * 2 : 40 + (i % 2) * 0.5,
    }));
    const flatV = judgeHeap(flat, 5);
    expect(flatV.ok).toBe(true);
    expect(Math.abs(flatV.slopeMBPerH!)).toBeLessThan(1);
    const climb = flat.map((p) => ({ t: p.t, mb: 40 + (p.t / 3_600_000) * 30 }));
    expect(judgeHeap(climb, 5)).toMatchObject({ ok: false, slopeMBPerH: 30 });
  });

  it('stats: nearest-rank percentile and least-squares slope', () => {
    expect(percentile([5, 1, 3, 2, 4], 50)).toBe(3);
    expect(percentile([], 50)).toBeNull();
    expect(
      linearSlope([
        { x: 0, y: 1 },
        { x: 1, y: 3 },
        { x: 2, y: 5 },
      ]),
    ).toBe(2);
    expect(linearSlope([{ x: 1, y: 1 }])).toBeNull();
  });
});
