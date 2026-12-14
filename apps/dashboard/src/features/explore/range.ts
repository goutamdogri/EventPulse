// Explore's time range and window: presets, custom ranges, and the window that fits the chart.

export const PRESETS = ['15m', '1h', '6h', '24h', '7d'] as const;
export type Preset = (typeof PRESETS)[number];
export const PRESET_MS: Record<Preset, number> = {
  '15m': 15 * 60_000,
  '1h': 60 * 60_000,
  '6h': 6 * 60 * 60_000,
  '24h': 24 * 60 * 60_000,
  '7d': 7 * 24 * 60 * 60_000,
};
export const PRESET_LABEL: Record<Preset, string> = {
  '15m': '15 min',
  '1h': '1 hour',
  '6h': '6 hours',
  '24h': '24 hours',
  '7d': '7 days',
};

export type Range = { preset: Preset } | { from: number; to: number };

export const WINDOW_NAMES = ['1m', '5m_s1m', '1h'] as const;
export type WindowName = (typeof WINDOW_NAMES)[number];
export type WindowChoice = 'auto' | WindowName;
export const WINDOW_LABEL: Record<WindowChoice, string> = {
  auto: 'Automatic',
  '1m': 'Per minute',
  '5m_s1m': '5 minutes, sliding',
  '1h': 'Per hour',
};
/** the query API's limits per window (docs/api-contract.md: widest range) */
export const WINDOW_SPEC: Record<WindowName, { slideMs: number; maxRangeMs: number }> = {
  '1m': { slideMs: 60_000, maxRangeMs: 48 * 3_600_000 },
  '5m_s1m': { slideMs: 60_000, maxRangeMs: 7 * 24 * 3_600_000 },
  '1h': { slideMs: 3_600_000, maxRangeMs: 90 * 24 * 3_600_000 },
};
export const MAX_POINTS = 20_000;

export const METRICS = ['count', 'value_count', 'sum', 'avg', 'min', 'max'] as const;
export type Metric = (typeof METRICS)[number];
export const METRIC_LABEL: Record<Metric, string> = {
  count: 'Events',
  value_count: 'Events with a value',
  sum: 'Sum of values',
  avg: 'Average value',
  min: 'Smallest value',
  max: 'Largest value',
};

/**
 * The range as query times. A preset ends at the next whole minute after `now`, so the same preset asked twice in a
 * minute is the same request (served from the cache), and moves on with the clock.
 */
export function resolveRange(r: Range, now: number): { from: number; to: number } {
  if ('from' in r) return { from: r.from, to: r.to };
  const to = Math.ceil((now + 1) / 60_000) * 60_000;
  return { from: to - PRESET_MS[r.preset], to };
}

/**
 * The finest window whose points fit: the range allowed for it, at most two points per pixel of chart, and the API's
 * 20,000 points over all types. `5m_s1m` is a smoothing choice, never automatic.
 */
export function autoWindow(spanMs: number, types: number, chartWidth: number): WindowName {
  for (const w of ['1m', '1h'] as const) {
    const points = spanMs / WINDOW_SPEC[w].slideMs;
    if (spanMs <= WINDOW_SPEC[w].maxRangeMs && points <= chartWidth * 2 && points * Math.max(1, types) <= MAX_POINTS)
      return w;
  }
  return '1h';
}
