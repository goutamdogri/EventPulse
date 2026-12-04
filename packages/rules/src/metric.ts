// S5-F7 (step 8a): the value a rule looks at, from one TENANT window. The processor emits one sub-aggregate per
// (tenant, type, window spec, window_start, src_partition) on aggregates.out; a tenant window is the sum over
// src_partition of the latest version of each (the rule engine, step 8b, keeps those).
//
//   count = Σ cnt   sum = Σ sum_value   min = min(min_value)   max = max(max_value)   avg = Σ sum_value / Σ value_cnt
//
// A window with no aggregate at all is count 0, sum 0, min / max / avg null: that is what makes absence rules work.
import type { Metric } from './model.js';

/** The numeric part of one aggregates.out record (schemas/aggregates/v1.avsc). */
export interface SubAggregate {
  cnt: number;
  value_cnt: number;
  sum_value: number;
  min_value: number | null;
  max_value: number | null;
}

/** A tenant window: its sub-aggregates combined. */
export interface WindowTotals extends SubAggregate {}

export const EMPTY_TOTALS: Readonly<WindowTotals> = Object.freeze({ cnt: 0, value_cnt: 0, sum_value: 0, min_value: null, max_value: null });

const minOf = (a: number | null, b: number | null) => (a === null ? b : b === null ? a : Math.min(a, b));
const maxOf = (a: number | null, b: number | null) => (a === null ? b : b === null ? a : Math.max(a, b));

/** Σ over src_partition. No sub-aggregates = the empty window. */
export function combine(subs: Iterable<SubAggregate>): WindowTotals {
  const t: WindowTotals = { ...EMPTY_TOTALS };
  for (const s of subs) {
    t.cnt += s.cnt;
    t.value_cnt += s.value_cnt;
    t.sum_value += s.sum_value;
    t.min_value = minOf(t.min_value, s.min_value);
    t.max_value = maxOf(t.max_value, s.max_value);
  }
  return t;
}

/** The metric of a tenant window; null when it has no meaning (min / max / avg of a window without values). */
export function metricValue(metric: Metric, t: WindowTotals): number | null {
  switch (metric) {
    case 'count':
      return t.cnt;
    case 'sum':
      return t.sum_value;
    case 'min':
      return t.min_value;
    case 'max':
      return t.max_value;
    case 'avg':
      return t.value_cnt > 0 ? t.sum_value / t.value_cnt : null;
  }
}
