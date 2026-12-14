import type { Series } from '../series/seriesSlice';
import { isOpen } from './throughput';

// "What changed": the types whose last few minutes differ most from the rest of the hour. The gateway keeps an hour
// of one-minute windows, so the comparison is the newest RECENT closed minutes against the closed minutes before them.

export const RECENT = 5;
/** fewer earlier minutes than this and a change is noise: the type is left out */
export const MIN_BASE = 10;

export interface Mover {
  type: string;
  /** average per minute over the last RECENT closed minutes */
  recent: number;
  /** average per minute over the closed minutes before them */
  base: number;
  /** recent / base - 1 */
  change: number;
}

const mean = (xs: number[]) => xs.reduce((a, b) => a + b, 0) / xs.length;

export function moverOf(s: Pick<Series, 'type' | 't' | 'v' | 'dts'>): Mover | null {
  const closed: number[] = [];
  for (let i = 0; i < s.t.length; i++) {
    const v = s.v[i];
    if (v !== null && v !== undefined && !isOpen(s, s.t[i]!)) closed.push(v);
  }
  if (closed.length < RECENT + MIN_BASE) return null;
  const recent = mean(closed.slice(-RECENT));
  const base = mean(closed.slice(0, -RECENT));
  if (base <= 0) return null;
  return { type: s.type, recent, base, change: recent / base - 1 };
}

/** The types that moved most, biggest change first (up or down), at most `n`. */
export function movers(series: readonly (Pick<Series, 'type' | 't' | 'v' | 'dts'> | undefined)[], n = 5): Mover[] {
  return series
    .map((s) => (s ? moverOf(s) : null))
    .filter((m): m is Mover => m !== null)
    .sort((a, b) => Math.abs(b.change) - Math.abs(a.change))
    .slice(0, n);
}
