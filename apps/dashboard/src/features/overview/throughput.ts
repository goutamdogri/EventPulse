import { createSelector } from '@reduxjs/toolkit';
import { OTHER_TYPE, TOTAL_TYPE } from '@eventpulse/realtime-protocol';
import type { RootState } from '../../app/store';
import { seriesKey, type Series } from '../series/seriesSlice';
import { OVERVIEW_TOP, OVERVIEW_TOTAL, WINDOW_MS } from './specs';

// The throughput chart's data, independent of the chart library (uPlot and Recharts read the same thing):
// one x array (window starts) and, per line, the values aligned to it.
//
// The open window: the newest minute is still being counted, so its value is lower than a full minute's. Drawn as a
// solid point it looks like traffic collapsing (found in step 3). It is cut from the solid line and given as a
// dashed `tail` instead: the value is true, the dash says "so far".

export type LineKind = 'type' | 'other' | 'total';

export interface ThroughputLine {
  type: string;
  kind: LineKind;
  /** aligned to `xs`; null where the line has no point or the window is still open */
  ys: (number | null)[];
  /** the last closed point to each open one, drawn dashed; null when nothing is open */
  tail: [number, number][] | null;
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
      const open: [number, number][] = [];
      for (let i = 0; i < s.t.length; i++) {
        const t = s.t[i]!;
        const v = s.v[i] ?? null;
        if (v === null) continue;
        if (isOpen(s, t)) open.push([t, v]);
        else {
          ys[index.get(t)!] = v;
          lastClosed = [t, v];
        }
      }
      const tail = open.length ? [...(lastClosed ? [lastClosed] : []), ...open] : null;
      return { type: s.type, kind, ys, tail, dts: s.dts };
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
