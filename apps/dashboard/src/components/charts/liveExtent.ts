import type { UiState } from '@eventpulse/realtime-protocol';

// The "no flat line" rule (dashboard plan step 3), as geometry every chart uses (the SVG LiveLine here, the canvas
// charts of step 4): the x-axis follows gateway time, the line is drawn only through real points and ends at the
// newest one, and the time since the data stopped is a shaded gap, labelled when the pipeline stalled or the
// connection is gone. A chart never invents a value for time it has no data for.

export interface LiveExtent {
  /** visible x range, gateway ms */
  x0: number;
  x1: number;
  /** real points inside the range (and the one just before it, so the line enters from the edge) */
  points: [t: number, v: number | null][];
  /** where the data stops; the line never passes it */
  lastT: number | null;
  /** the shaded span from the newest data to now, or null when the data is current */
  gap: { from: number; to: number; label: string | null } | null;
}

/** Gaps shorter than this are normal delivery delay, not worth shading. */
export const GAP_MIN_MS = 10_000;

const GAP_LABEL: Partial<Record<UiState, string>> = {
  stalled: 'Pipeline stalled',
  offline: 'Not connected',
  stale: 'No data',
  no_new_data: 'No new events',
};

/**
 * @param t       point times, ascending (window starts)
 * @param dts     newest data timestamp of the series: where the data really stops (a minute window's point sits at
 *                its start, but its data runs up to dts)
 * @param now     gateway-clock now (the right edge)
 */
export function liveExtent(
  t: readonly number[],
  v: readonly (number | null)[],
  dts: number | null,
  now: number,
  spanMs: number,
  state: UiState,
): LiveExtent {
  const x0 = now - spanMs;
  const points: [number, number | null][] = [];
  for (let i = 0; i < t.length; i++) {
    const ti = t[i]!;
    if (ti > now) break;
    if (ti >= x0 || t[i + 1] === undefined || t[i + 1]! >= x0) points.push([ti, v[i] ?? null]);
  }
  const lastT = points.length ? points[points.length - 1]![0] : null;
  const dataEnd = dts ?? lastT;
  const quiet = state === 'live' || state === 'lagging' || state === 'unknown';
  const gap =
    dataEnd !== null && !quiet && now - dataEnd >= GAP_MIN_MS
      ? { from: Math.max(x0, dataEnd), to: now, label: GAP_LABEL[state] ?? null }
      : null;
  return { x0, x1: now, points, lastT, gap };
}

/** SVG path through the points (null values break the line). x maps [x0, x1] to [0, w]; y maps [0, max] to [h, 0]. */
export function extentPath(e: LiveExtent, w: number, h: number, max: number): string {
  const sx = (t: number) => ((t - e.x0) / (e.x1 - e.x0)) * w;
  const sy = (v: number) => h - (max > 0 ? (v / max) * h : 0);
  let d = '';
  let pen = false;
  for (const [t, v] of e.points) {
    if (v === null) {
      pen = false;
      continue;
    }
    d += `${pen ? 'L' : 'M'}${sx(t).toFixed(1)} ${sy(v).toFixed(1)} `;
    pen = true;
  }
  return d.trim();
}
