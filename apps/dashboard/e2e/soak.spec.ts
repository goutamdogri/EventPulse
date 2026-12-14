import { expect, test } from '@playwright/test';
import { judgeHeap, judgeRun } from '../src/features/perf/budget';
import type { PerfSnapshot } from '../src/features/perf/perfMonitor';
import { heapAfterGc, openOverview, sample, startFlood, stopFlood, target, writeResult } from './perfKit';

// S9-F9, the soak (dashboard plan 7.1, deferred run D-7.2): the Overview for an hour at a steady high rate. Every 30 s
// a forced GC then the JS heap (CDP), and the counters; at the end a least-squares slope of the heap after a 5-minute
// warm-up. Fails on a slope above SOAK_MAX_MB_PER_H (a first guess; set it from the first runs, docs/perf-budget.md),
// and on the frame-rate / long-task / data-age budget over the hour.
//
//   make up && make demo-seed && make dashboard-perf-preview, then make dashboard-soak
//   SOAK_MIN=5 for a short rehearsal; PERF_RATE for the input rate (default 2000/s)

const MINUTES = Number(process.env.SOAK_MIN ?? 60);
const MAX_MB_PER_H = Number(process.env.SOAK_MAX_MB_PER_H ?? 5);
const HEAP_EVERY_S = 30;

test(`[G42.soak] Overview for ${MINUTES} min: no heap growth trend`, async ({ page, context }) => {
  test.setTimeout((MINUTES * 60 + 180) * 1000);
  const cdp = await context.newCDPSession(page);
  await openOverview(context, page);
  const flood = startFlood({ steadyS: MINUTES * 60 + 30, spikeS: 0, spikeX: 1 });
  const heap: { t: number; mb: number }[] = [];
  const counters: PerfSnapshot[] = [];
  try {
    const t0 = Date.now();
    for (let i = 0; i < (MINUTES * 60) / HEAP_EVERY_S; i++) {
      const last = await sample(page, HEAP_EVERY_S);
      counters.push(last[last.length - 1]!);
      heap.push({ t: Date.now() - t0, mb: await heapAfterGc(cdp) });
    }
    const heapVerdict = judgeHeap(heap, MAX_MB_PER_H, Math.min(5 * 60_000, (MINUTES * 60_000) / 4));
    const run = judgeRun(counters);
    const file = writeResult(`soak-${target()}-${MINUTES}min`, {
      target: target(),
      minutes: MINUTES,
      maxMBPerH: MAX_MB_PER_H,
      heapVerdict,
      run,
      heap,
      counters,
    });
    await test.info().attach('soak', { path: file, contentType: 'application/json' });
    expect(heapVerdict.ok, `heap slope ${heapVerdict.slopeMBPerH} MB/h (max ${MAX_MB_PER_H})`).toBe(true);
    // over an hour the run is judged on 30 s samples: the frame-rate, long-task and data-age budget still applies
    expect(run.failures.filter((f) => !f.startsWith('only'))).toEqual([]);
  } finally {
    stopFlood(flood);
  }
});
