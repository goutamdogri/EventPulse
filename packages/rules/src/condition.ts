// S5-F7 (step 8a): does a window breach a rule's condition, or clear it (hysteresis)?
//
//   op             breached                      cleared (clear_value cv, default = value: no hysteresis)
//   >   value v    x > v                         x <= cv
//   >=  v          x >= v                        x < cv
//   <   v          x < v                         x >= cv
//   <=  v          x <= v                        x > cv
//   rate_of_change_pct_gt v   pct > v            pct <= cv        pct = (x - prev) / |prev| x 100
//   rate_of_change_pct_lt v   pct < -v           pct >= -cv       (v, cv are magnitudes: "fell by more than v %")
//   absent         count == 0                    count > 0
//
// A null value (min / max / avg of a window without values; a rate with prev 0 or null) is neither breached nor
// cleared: the state is held. Except absent, which only looks at the count.
import type { RuleCondition } from './model.js';

export interface Evaluation {
  breached: boolean;
  cleared: boolean;
  /** False when the value had no meaning (null value, or a rate without a usable previous value): state held. */
  evaluable: boolean;
  /** What was compared: the metric, or the percent change for rate ops; null when not evaluable. */
  observed: number | null;
}

const HELD: Evaluation = { breached: false, cleared: false, evaluable: false, observed: null };

/** `value` = the metric of this window, `prev` = of the previous evaluated window, `count` = Σ cnt of this window. */
export function evaluate(c: RuleCondition, value: number | null, prev: number | null, count: number): Evaluation {
  if (c.op === 'absent') return { breached: count === 0, cleared: count > 0, evaluable: true, observed: count };
  if (value === null) return HELD;
  const v = c.value as number;
  const cv = c.clear_value ?? v;
  switch (c.op) {
    case '>':
      return { breached: value > v, cleared: value <= cv, evaluable: true, observed: value };
    case '>=':
      return { breached: value >= v, cleared: value < cv, evaluable: true, observed: value };
    case '<':
      return { breached: value < v, cleared: value >= cv, evaluable: true, observed: value };
    case '<=':
      return { breached: value <= v, cleared: value > cv, evaluable: true, observed: value };
    case 'rate_of_change_pct_gt':
    case 'rate_of_change_pct_lt': {
      // No previous value, or 0: the percent change is undefined (documented: never a breach, never a clear).
      if (prev === null || prev === 0) return HELD;
      const pct = ((value - prev) / Math.abs(prev)) * 100;
      return c.op === 'rate_of_change_pct_gt'
        ? { breached: pct > v, cleared: pct <= cv, evaluable: true, observed: pct }
        : { breached: pct < -v, cleared: pct >= -cv, evaluable: true, observed: pct };
    }
  }
}

export const breached = (c: RuleCondition, value: number | null, prev: number | null, count: number) => evaluate(c, value, prev, count).breached;
export const cleared = (c: RuleCondition, value: number | null, prev: number | null, count: number) => evaluate(c, value, prev, count).cleared;
