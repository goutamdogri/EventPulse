// How many keys a membership change moves, and where to (Stage 6, step 4b, S6-F4).

import type { Router } from './baselines.js';

export interface DiffResult {
  total: number;
  moved: number;
  fraction: number;
  /** "from->to" -> keys */
  byFromTo: Map<string, number>;
  /** node -> keys that moved to it */
  movedTo: Map<string, number>;
  /** node -> keys that moved away from it */
  movedFrom: Map<string, number>;
}

export function diff(before: Router, after: Router, keys: Iterable<string>): DiffResult {
  const r: DiffResult = { total: 0, moved: 0, fraction: 0, byFromTo: new Map(), movedTo: new Map(), movedFrom: new Map() };
  const inc = (m: Map<string, number>, k: string) => m.set(k, (m.get(k) ?? 0) + 1);
  for (const k of keys) {
    r.total++;
    const a = before.lookup(k);
    const b = after.lookup(k);
    if (a === b) continue;
    r.moved++;
    inc(r.byFromTo, `${a}->${b}`);
    inc(r.movedTo, b);
    inc(r.movedFrom, a);
  }
  r.fraction = r.total === 0 ? 0 : r.moved / r.total;
  return r;
}
