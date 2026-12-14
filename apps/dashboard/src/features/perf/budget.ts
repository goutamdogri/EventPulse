import type { PerfSnapshot } from './perfMonitor';
import { linearSlope, percentile, round } from './stats';

// The browser budget (S9-F9, docs/perf-budget.md) as code: e2e/perf.spec.ts and soak.spec.ts judge their samples
// with it, and the unit tests pin what it accepts. Pure (no DOM, no Vite).

export const BUDGET = {
  /** median over the run of the 10 s frame rate p50 */
  fpsP50Min: 55,
  /** long tasks per minute over the run ("rare") */
  longTasksPerMinMax: 2,
  /** no single long task longer than this */
  longTaskMaxMs: 250,
  /** p95 of the data age over the run: the freshness SLO */
  dataAgeP95MaxS: 5,
  /** store updates from the stream per second, in any 10 s window (G41; the middleware's 100 ms floor) */
  flushesPerSMax: 10,
} as const;

export interface RunVerdict {
  ok: boolean;
  failures: string[];
  /** what goes into docs/perf-budget.md's "Measured" cells */
  summary: {
    samples: number;
    seconds: number;
    fpsP50: number | null;
    fpsP5Worst: number | null;
    slowFramesPerS: number | null;
    longTasks: number;
    longTasksPerMin: number | null;
    longTaskMaxMs: number;
    commitsPerS: number | null;
    flushP95Ms: number | null;
    latencyP95Ms: number | null;
    /** the most framesFlushed in any sample's window, per second (G41: at most 10) */
    flushesPerSMax: number;
    dataAgeP95S: number | null;
    heapMB: { first: number | null; last: number | null };
  };
}

const nums = (xs: (number | null)[]) => xs.filter((x): x is number => x !== null);

/** Judge a run's once-a-second snapshots (oldest first). */
export function judgeRun(samples: readonly PerfSnapshot[], budget = BUDGET): RunVerdict {
  const failures: string[] = [];
  const first = samples[0];
  const last = samples[samples.length - 1];
  const seconds = first && last ? (last.at - first.at) / 1000 : 0;
  const longTasks = first && last ? last.longTasks.total - first.longTasks.total : 0;
  const summary: RunVerdict['summary'] = {
    samples: samples.length,
    seconds: round(seconds)!,
    fpsP50: round(percentile(nums(samples.map((s) => s.fps.p50)), 50)),
    fpsP5Worst: round(nums(samples.map((s) => s.fps.p5)).reduce((m, x) => Math.min(m, x), Infinity)),
    slowFramesPerS: round(percentile(nums(samples.map((s) => s.fps.slowFramesPerS)), 50)),
    longTasks,
    longTasksPerMin: seconds > 0 ? round((longTasks / seconds) * 60, 2) : null,
    longTaskMaxMs: last?.longTasks.maxMs ?? 0,
    commitsPerS: round(
      percentile(
        samples.map((s) => s.commits.perS),
        50,
      ),
    ),
    flushP95Ms: round(percentile(nums(samples.map((s) => s.redux.flushP95Ms)), 50), 2),
    latencyP95Ms: round(percentile(nums(samples.map((s) => s.latency.p95Ms)), 50)),
    flushesPerSMax: samples.reduce((m, s) => Math.max(m, s.redux.byType['realtime/framesFlushed'] ?? 0), 0),
    dataAgeP95S: round(percentile(nums(samples.map((s) => s.dataAgeS)), 95)),
    heapMB: { first: first?.heap.usedMB ?? null, last: last?.heap.usedMB ?? null },
  };
  if (samples.length < 10) failures.push(`only ${samples.length} samples`);
  if (summary.fpsP50 === null) failures.push('no frame rate measured');
  else if (summary.fpsP50 < budget.fpsP50Min) failures.push(`frame rate p50 ${summary.fpsP50} < ${budget.fpsP50Min}`);
  if (summary.longTasksPerMin !== null && summary.longTasksPerMin > budget.longTasksPerMinMax)
    failures.push(`${summary.longTasksPerMin} long tasks per minute > ${budget.longTasksPerMinMax}`);
  if (summary.longTaskMaxMs > budget.longTaskMaxMs)
    failures.push(`a long task of ${summary.longTaskMaxMs} ms > ${budget.longTaskMaxMs} ms`);
  if (summary.flushesPerSMax > budget.flushesPerSMax)
    failures.push(`${summary.flushesPerSMax} store flushes a second > ${budget.flushesPerSMax}`);
  if (summary.dataAgeP95S === null) failures.push('no data age: is the Overview receiving data?');
  else if (summary.dataAgeP95S > budget.dataAgeP95MaxS)
    failures.push(`data age p95 ${summary.dataAgeP95S} s > ${budget.dataAgeP95MaxS} s`);
  return { ok: failures.length === 0, failures, summary };
}

export interface HeapVerdict {
  ok: boolean;
  /** MB per hour, least squares over the samples after the warm-up */
  slopeMBPerH: number | null;
  samples: number;
}

/**
 * The soak's heap trend: samples taken after a forced GC, in MB, with their time in ms. The first `warmupMs` are left
 * out (caches and the series fill up to their caps). Fails on a slope above `maxMBPerH`.
 */
export function judgeHeap(
  samples: readonly { t: number; mb: number }[],
  maxMBPerH: number,
  warmupMs = 5 * 60_000,
): HeapVerdict {
  const t0 = samples[0]?.t ?? 0;
  const kept = samples.filter((s) => s.t - t0 >= warmupMs);
  const slope = linearSlope(kept.map((s) => ({ x: (s.t - t0) / 3_600_000, y: s.mb })));
  return { ok: slope !== null && slope <= maxMBPerH, slopeMBPerH: round(slope, 2), samples: kept.length };
}
