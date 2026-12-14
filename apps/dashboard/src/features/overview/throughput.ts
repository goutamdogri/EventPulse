import { createSelector } from '@reduxjs/toolkit';
import { OTHER_TYPE, TOTAL_TYPE } from '@eventpulse/realtime-protocol';
import type { RootState } from '../../app/store';
import { seriesKey, type Series } from '../series/seriesSlice';
import { OVERVIEW_TOP, OVERVIEW_TOTAL, WINDOW_MS } from './specs';

// The throughput chart's data, independent of the chart library (uPlot and Recharts read the same thing):
// one x array (window starts) and, per line, the values aligned to it.
//
// The open window: the newest minute is still being counted, so its count is lower than a full minute's. Drawn as a
// solid point it looks like traffic collapsing (found in step 3); drawn as its count so far, even dashed, every line
// still dives at the right edge and reads as an outage. So the open minute is drawn at its **pace**: the count so far
// over the part of the window the data covers (up to its newest data, `dts`), scaled to a minute, as a dashed `tail`
// from the last closed point. Under MIN_COVER_MS covered the pace is too noisy (2 events in 3 s is "40 a minute"): the
// tail is left out and the line ends at the last closed minute. `open` keeps the true count for the tooltip.

export type LineKind = 'type' | 'other' | 'total';

export interface ThroughputLine {
  type: string;
  kind: LineKind;
  /** aligned to `xs`; null where the line has no point or the window is still open */
  ys: (number | null)[];
  /** the last closed point to each open one at its pace (per minute), drawn dashed; null when nothing is drawn open */
  tail: [number, number][] | null;
  /** the newest open window: its count so far, and the seconds of it the data covers; null when none is open */
  open: { ws: number; count: number; coveredS: number } | null;
  /** newest data timestamp of this line */
  dts: number;
}

export interface Throughput {
  xs: number[];
  lines: ThroughputLine[];
}

export const LABELS: Record<string, string> = { [TOTAL_TYPE]: 'All types', [OTHER_TYPE]: 'Other types' };
export const labelOf = (type: string) => LABELS[type] ?? type;

const EMPTY: Throughput = { xs: [], lines: [] };

/** Is point i of a series still being counted? Its window ends after the newest data that went into it. */
export const isOpen = (s: Pick<Series, 'dts'>, ws: number) => ws + WINDOW_MS > s.dts;

/** Below this much of a window covered, an open window's pace is not drawn. */
export const MIN_COVER_MS = 15_000;

/** An open window's count as a full window's: count / covered x window; null while too little is covered. */
export function paceOf(count: number, ws: number, dts: number): number | null {
  const covered = Math.min(WINDOW_MS, dts - ws);
  return covered < MIN_COVER_MS ? null : (count * WINDOW_MS) / covered;
}

export const selectOverviewTop = (s: RootState) => s.series.subs[OVERVIEW_TOP.id]?.top;

export const selectThroughput = createSelector(
  [(s: RootState) => s.series.entities, selectOverviewTop],
  (entities, top): Throughput => {
    const pick = (sub: string, type: string) => entities[seriesKey(sub, type)];
    const parts: [Series, LineKind][] = [];
    for (const t of top ?? []) {
      const s = pick(OVERVIEW_TOP.id, t);
      if (s) parts.push([s, 'type']);
    }
    const other = pick(OVERVIEW_TOP.id, OTHER_TYPE);
    if (other) parts.push([other, 'other']);
    const total = pick(OVERVIEW_TOTAL.id, TOTAL_TYPE);
    if (total) parts.push([total, 'total']);
    if (parts.length === 0) return EMPTY;

    const xs = [...new Set(parts.flatMap(([s]) => s.t))].sort((a, b) => a - b);
    const index = new Map(xs.map((x, i) => [x, i]));
    const lines = parts.map(([s, kind]): ThroughputLine => {
      const ys: (number | null)[] = new Array<number | null>(xs.length).fill(null);
      let lastClosed: [number, number] | null = null;
      const paced: [number, number][] = [];
      let open: ThroughputLine['open'] = null;
      for (let i = 0; i < s.t.length; i++) {
        const t = s.t[i]!;
        const v = s.v[i] ?? null;
        if (v === null) continue;
        if (isOpen(s, t)) {
          open = { ws: t, count: v, coveredS: Math.max(0, Math.min(WINDOW_MS, s.dts - t)) / 1000 };
          const p = paceOf(v, t, s.dts);
          if (p !== null) paced.push([t, p]);
        } else {
          ys[index.get(t)!] = v;
          lastClosed = [t, v];
        }
      }
      const tail = paced.length ? [...(lastClosed ? [lastClosed] : []), ...paced] : null;
      return { type: s.type, kind, ys, tail, open, dts: s.dts };
    });
    return { xs, lines };
  },
);

/** The newest closed window of a line and its value: the table's "last minute". */
export function lastClosed(s: Pick<Series, 't' | 'v' | 'dts'> | undefined): { ws: number; v: number } | null {
  if (!s) return null;
  for (let i = s.t.length - 1; i >= 0; i--) {
    const v = s.v[i];
    if (v !== null && v !== undefined && !isOpen(s, s.t[i]!)) return { ws: s.t[i]!, v };
  }
  return null;
}
