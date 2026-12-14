import { expect, test } from '@playwright/test';
import { judgeRun } from '../src/features/perf/budget';
import {
  cpuRates,
  experimentMode,
  openOverview,
  sample,
  startFlood,
  stopFlood,
  target,
  throttle,
  writeResult,
} from './perfKit';

// S9-F9, the spike run (dashboard plan 7.1, deferred run D-7.1): the Overview on a synthetic tenant fed by
// agg-flood, 60 s steady then 60 s at x100, with the CPU throttled 4x, then 6x (Chromium through CDP). One snapshot
// of window.__ep_perf a second; the run fails if the budget (src/features/perf/budget.ts) fails, in either phase.
//
//   make up && make demo-seed && make dashboard-perf-preview   (a perf build behind the edge), then
//   make dashboard-perf                                         (this spec)
//   PERF_TARGET=mock DASHBOARD_URL=http://localhost:5173 ...    20 s against the mock gateway's flood, no backend
//   PERF_URL_EXTRA=&render=per-message (or &cap=0)              an experiment mode: recorded, not judged (D-7.3)

const STEADY_S = Number(process.env.PERF_STEADY_S ?? (target() === 'mock' ? 10 : 60));
const SPIKE_S = Number(process.env.PERF_SPIKE_S ?? (target() === 'mock' ? 10 : 60));

for (const rate of target() === 'mock' ? [Number(process.env.PERF_CPU ?? 1)] : cpuRates()) {
  test(`[G41.spike] Overview through a x100 spike at ${rate}x CPU throttling`, async ({ page, context }) => {
    test.setTimeout((STEADY_S + SPIKE_S + 120) * 1000);
    const cdp = await context.newCDPSession(page);
    await openOverview(context, page);
    await throttle(cdp, rate);
    // the flood starts once the page is live, so "steady" and "spike" line up with the samples
    const flood = startFlood({ steadyS: STEADY_S, spikeS: SPIKE_S, spikeX: 100 });
    try {
      const steady = await sample(page, STEADY_S);
      const spike = await sample(page, SPIKE_S);
      const verdicts = { steady: judgeRun(steady), spike: judgeRun(spike) };
      const mode = experimentMode();
      const file = writeResult(`spike-${target()}-${rate}x${mode ? `-${mode}` : ''}`, {
        target: target(),
        experimentMode: mode,
        cpuThrottling: rate,
        verdicts,
        samples: { steady, spike },
      });
      await test.info().attach('perf', { path: file, contentType: 'application/json' });
      // an experiment mode breaks a rule on purpose (D-7.3): its numbers are the "before", nothing has to pass
      if (mode) return;
      expect(verdicts.steady.failures, 'steady phase').toEqual([]);
      expect(verdicts.spike.failures, 'spike phase').toEqual([]);
    } finally {
      stopFlood(flood);
      await throttle(cdp, 1);
    }
  });
}
