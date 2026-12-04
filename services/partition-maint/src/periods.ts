// Period arithmetic of the time partitions (Stage 6, step 3b, S6-F1). Pure: no database, no clock.
// Boundaries are UTC (no DST), the same as the SQL helpers of db/shard-migrations/0002 (ep_partition_start / _next /
// _name), so the service and the migrations name and bound partitions identically.

export type Granularity = 'day' | 'month';

/** Start of the period that contains t (UTC). */
export function periodStart(g: Granularity, t: number): number {
  const d = new Date(t);
  return g === 'day' ? Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate()) : Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), 1);
}

/** Start of the next period. */
export function periodNext(g: Granularity, lo: number): number {
  const d = new Date(lo);
  return g === 'day' ? Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate() + 1) : Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 1);
}

const pad = (n: number) => String(n).padStart(2, '0');

/** <table>_pYYYYMMDD (day) | <table>_pYYYYMM (month): the names ep_partition_name gives. */
export function partitionName(table: string, g: Granularity, lo: number): string {
  const d = new Date(lo);
  const ym = `${d.getUTCFullYear()}${pad(d.getUTCMonth() + 1)}`;
  return `${table}_p${g === 'day' ? ym + pad(d.getUTCDate()) : ym}`;
}

/** The period a partition name stands for, or null when the name is not one of this table's period partitions. */
export function periodOfName(table: string, g: Granularity, name: string): { lo: number; hi: number } | null {
  const m = name.match(g === 'day' ? /^(.*)_p(\d{4})(\d{2})(\d{2})$/ : /^(.*)_p(\d{4})(\d{2})$/);
  if (!m || m[1] !== table) return null;
  const [y, mo] = [Number(m[2]), Number(m[3])];
  const day = g === 'day' ? Number(m[4]) : 1;
  if (mo < 1 || mo > 12 || day < 1 || day > 31) return null;
  const lo = Date.UTC(y, mo - 1, day);
  if (new Date(lo).getUTCMonth() !== mo - 1) return null; // e.g. 20260231
  return { lo, hi: periodNext(g, lo) };
}

export interface Period {
  name: string;
  lo: number;
  hi: number;
}

/** Every period from the one containing `from` through the one containing `to`. */
export function periodsBetween(table: string, g: Granularity, from: number, to: number): Period[] {
  const out: Period[] = [];
  for (let lo = periodStart(g, from); lo <= to; lo = periodNext(g, lo)) out.push({ name: partitionName(table, g, lo), lo, hi: periodNext(g, lo) });
  return out;
}

/**
 * Whole partitions only: a partition is expired when its upper bound is at least `retentionMs` in the past, i.e. its
 * NEWEST possible row is older than the retention.
 */
export const isExpired = (hi: number, now: number, retentionMs: number) => hi <= now - retentionMs;

/**
 * Partition bound text as pg_get_expr(relpartbound) prints it: FOR VALUES FROM ('2026-12-01 00:00:00+00') TO (...).
 * Returns null for DEFAULT or anything else.
 */
export function parseBound(bound: string): { lo: number; hi: number } | null {
  const m = bound.match(/^FOR VALUES FROM \('([^']+)'\) TO \('([^']+)'\)$/);
  if (!m) return null;
  const iso = (s: string) => Date.parse(s.replace(' ', 'T').replace(/([+-]\d{2})$/, '$1:00'));
  const lo = iso(m[1]);
  const hi = iso(m[2]);
  return Number.isFinite(lo) && Number.isFinite(hi) ? { lo, hi } : null;
}
