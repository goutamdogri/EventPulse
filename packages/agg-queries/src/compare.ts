// Window-by-window comparison of two aggregate sources (S4-F7, the core of tools/agg-compare and the golden tests).
// Pure.
//
// Rows are matched on (type, windowStart). A difference is one of:
//   missing   in left, not in right          extra   in right, not in left
//   value     both present, some field differs: cnt and valueCnt exactly; sum, min, max within a relative tolerance
//             (float sums depend on the order of addition; the test fixtures use values that are multiples of 0.25,
//             so with tolerance 0 they must match exactly). min / max: null only equals null.
// maxReceivedAt is not compared: it is metadata (freshness), and Path B carries it per partition.

import type { AggRow } from './sources.js';

export type DiffKind = 'missing' | 'extra' | 'value';

export interface FieldDiff {
  field: 'cnt' | 'valueCnt' | 'sum' | 'min' | 'max';
  left: number | null;
  right: number | null;
}

export interface WindowDiff {
  kind: DiffKind;
  type: string;
  windowStart: string;
  left?: AggRow;
  right?: AggRow;
  fields: FieldDiff[];
}

export interface CompareResult {
  equal: boolean;
  leftWindows: number;
  rightWindows: number;
  matched: number;
  diffs: WindowDiff[];
}

export interface CompareOptions {
  /** Relative tolerance for sum / min / max: |a - b| <= tol * max(1, |a|, |b|). Default 1e-9; 0 = exact. */
  tolerance?: number;
}

const key = (r: Pick<AggRow, 'type' | 'windowStart'>) => `${r.type}\u0000${r.windowStart}`;

export function floatEqual(a: number | null, b: number | null, tol: number): boolean {
  if (a === null || b === null) return a === b;
  if (tol === 0) return a === b;
  return Math.abs(a - b) <= tol * Math.max(1, Math.abs(a), Math.abs(b));
}

export function fieldDiffs(l: AggRow, r: AggRow, tol: number): FieldDiff[] {
  const out: FieldDiff[] = [];
  if (l.cnt !== r.cnt) out.push({ field: 'cnt', left: l.cnt, right: r.cnt });
  if (l.valueCnt !== r.valueCnt) out.push({ field: 'valueCnt', left: l.valueCnt, right: r.valueCnt });
  if (!floatEqual(l.sum, r.sum, tol)) out.push({ field: 'sum', left: l.sum, right: r.sum });
  if (!floatEqual(l.min, r.min, tol)) out.push({ field: 'min', left: l.min, right: r.min });
  if (!floatEqual(l.max, r.max, tol)) out.push({ field: 'max', left: l.max, right: r.max });
  return out;
}

export function compareAggs(left: AggRow[], right: AggRow[], opts: CompareOptions = {}): CompareResult {
  const tol = opts.tolerance ?? 1e-9;
  const byKey = (rows: AggRow[], side: string) => {
    const m = new Map<string, AggRow>();
    for (const r of rows) {
      const k = key(r);
      if (m.has(k)) throw new Error(`${side} has two rows for type ${r.type} window ${r.windowStart} (a query that does not merge per key)`);
      m.set(k, r);
    }
    return m;
  };
  const L = byKey(left, 'left');
  const R = byKey(right, 'right');
  const diffs: WindowDiff[] = [];
  let matched = 0;
  for (const [k, l] of L) {
    const r = R.get(k);
    if (!r) {
      diffs.push({ kind: 'missing', type: l.type, windowStart: l.windowStart, left: l, fields: [] });
      continue;
    }
    const fields = fieldDiffs(l, r, tol);
    if (fields.length > 0) diffs.push({ kind: 'value', type: l.type, windowStart: l.windowStart, left: l, right: r, fields });
    else matched++;
  }
  for (const [k, r] of R) if (!L.has(k)) diffs.push({ kind: 'extra', type: r.type, windowStart: r.windowStart, right: r, fields: [] });
  diffs.sort((a, b) => (a.type === b.type ? a.windowStart.localeCompare(b.windowStart) : a.type.localeCompare(b.type)));
  return { equal: diffs.length === 0, leftWindows: L.size, rightWindows: R.size, matched, diffs };
}

/** Human-readable report (tools/agg-compare). */
export function formatDiffs(res: CompareResult, labels: { left: string; right: string }, limit = 50): string {
  const lines = [`${labels.left}: ${res.leftWindows} window(s), ${labels.right}: ${res.rightWindows} window(s), equal: ${res.matched}, different: ${res.diffs.length}`];
  for (const d of res.diffs.slice(0, limit)) {
    const where = `${d.type} @ ${d.windowStart}`;
    if (d.kind === 'missing') lines.push(`  missing in ${labels.right}: ${where} (${labels.left} cnt ${d.left!.cnt})`);
    else if (d.kind === 'extra') lines.push(`  extra in ${labels.right}:   ${where} (${labels.right} cnt ${d.right!.cnt})`);
    else lines.push(`  differs:            ${where}: ${d.fields.map((f) => `${f.field} ${f.left} vs ${f.right}`).join(', ')}`);
  }
  if (res.diffs.length > limit) lines.push(`  ... ${res.diffs.length - limit} more`);
  return lines.join('\n');
}
