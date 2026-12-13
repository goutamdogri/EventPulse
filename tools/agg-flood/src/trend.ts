// `agg-flood report`: the gateway's memory trend over a soak, from the CSV scripts/gw-sample.sh writes
// (.run/ws-load/<run>.csv). The budget (docs/perf-budget.md): the RSS slope over the last 50 minutes, by least squares,
// below 1 MB per 10 minutes. The first minutes (warm-up, connection ramp, heap growth to its working size) are left out.

export interface Sample {
  [column: string]: number;
}

export function parseCsv(text: string): Sample[] {
  const lines = text.trim().split('\n').filter((l) => l && !l.startsWith('#'));
  const head = lines[0].split(',').map((h) => h.trim());
  return lines.slice(1).map((l) => {
    const cells = l.split(',');
    return Object.fromEntries(head.map((h, i) => [h, Number(cells[i])]));
  });
}

/** Least-squares slope and intercept of y over x. */
export function fit(xs: number[], ys: number[]): { slope: number; intercept: number; r2: number } {
  const n = xs.length;
  if (n < 2) return { slope: NaN, intercept: NaN, r2: NaN };
  const mx = xs.reduce((a, b) => a + b, 0) / n;
  const my = ys.reduce((a, b) => a + b, 0) / n;
  let sxy = 0;
  let sxx = 0;
  let syy = 0;
  for (let i = 0; i < n; i++) {
    sxy += (xs[i] - mx) * (ys[i] - my);
    sxx += (xs[i] - mx) ** 2;
    syy += (ys[i] - my) ** 2;
  }
  const slope = sxy / sxx;
  return { slope, intercept: my - slope * mx, r2: syy === 0 ? 1 : (sxy * sxy) / (sxx * syy) };
}

const q = (xs: number[], p: number) => {
  const s = xs.filter(Number.isFinite).sort((a, b) => a - b);
  return s.length ? s[Math.min(s.length - 1, Math.floor(p * s.length))] : NaN;
};

export interface TrendReport {
  samples: number;
  window_min: number;
  rss_mb: { first: number; last: number; max: number; slope_mb_per_10min: number; r2: number };
  heap_mb: { first: number; last: number; max: number; slope_mb_per_10min: number };
  loop_p99_ms: { p50: number; max: number };
  cpu_pct: { avg: number; max: number };
  fds: { max: number };
  budget: { rss_slope_mb_per_10min_max: number; pass: boolean };
}

/** The trend over the last `lastMin` minutes of the samples (elapsed_s column, seconds since the run started). */
export function trend(samples: Sample[], lastMin = 50, budgetMbPer10Min = 1): TrendReport {
  const end = samples.at(-1)?.elapsed_s ?? 0;
  const xs = samples.filter((s) => s.elapsed_s >= end - lastMin * 60);
  const per10 = (k: string) => fit(xs.map((s) => s.elapsed_s), xs.map((s) => s[k])).slope * 600;
  const rssFit = fit(xs.map((s) => s.elapsed_s), xs.map((s) => s.rss_mb));
  const col = (k: string) => xs.map((s) => s[k]).filter(Number.isFinite);
  const avg = (v: number[]) => v.reduce((a, b) => a + b, 0) / (v.length || 1);
  const r = (v: number, d = 2) => +v.toFixed(d);
  const slope = r(rssFit.slope * 600, 3);
  return {
    samples: xs.length,
    window_min: r((end - (xs[0]?.elapsed_s ?? end)) / 60, 1),
    rss_mb: { first: r(xs[0]?.rss_mb ?? NaN), last: r(xs.at(-1)?.rss_mb ?? NaN), max: r(Math.max(...col('rss_mb'))), slope_mb_per_10min: slope, r2: r(rssFit.r2, 3) },
    heap_mb: { first: r(xs[0]?.heap_mb ?? NaN), last: r(xs.at(-1)?.heap_mb ?? NaN), max: r(Math.max(...col('heap_mb'))), slope_mb_per_10min: r(per10('heap_mb'), 3) },
    loop_p99_ms: { p50: r(q(col('loop_p99_ms'), 0.5)), max: r(Math.max(...col('loop_p99_ms'))) },
    cpu_pct: { avg: r(avg(col('cpu_pct')), 1), max: r(Math.max(...col('cpu_pct')), 1) },
    fds: { max: Math.max(...col('fds')) },
    budget: { rss_slope_mb_per_10min_max: budgetMbPer10Min, pass: slope < budgetMbPer10Min },
  };
}
