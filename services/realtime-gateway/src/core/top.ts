// Top-N of an `aggregates` subscription with types ["*"] (plan step 7.1). Pure functions over the series store.
//
//   ranking    the tenant's types of the spec, by the subscription's metric in the reference window: the newest
//              `__total__` window that is final (every type's partials final), else the newest window. A type without a
//              cell there counts 0 for additive metrics (count, value_count, sum) and last otherwise; ties by name.
//              Ranking by the last complete window keeps the list steady inside a window (the current one is filling).
//   __other__  per retained `__total__` window, the sum over the types outside the top (additive metrics only), summed
//              from the type cells (not total minus top: exact for decimal sums).
//   a flush    membership unchanged: dirty cells of top types, `__other__` of dirty windows (any type's change also
//              changes `__total__` of its window, which is what marks the window dirty). Membership changed:
//              top_changed with the new list, every cell of the types that entered, dirty cells of those that stayed,
//              every `__other__` cell; removes for every retained cell of the types that left.

import { ADDITIVE_METRICS, OTHER_TYPE, TOTAL_TYPE } from '@eventpulse/realtime-protocol';
import type { Metric, WireCell } from '@eventpulse/realtime-protocol';
import type { Cell, SeriesStore } from '../state/series-store.js';
import { cellKey, project } from '../state/series-store.js';

export const toWireCell = (c: Cell, metric: Metric): WireCell => ({ key: cellKey(c.type, c.start), t: c.type, ws: c.start, v: project(c.merged, metric), f: c.final, dts: c.dataTs });

/** The window the ranking uses: the newest final `__total__` window, else the newest; null when the tenant has none. */
export function referenceWindow(store: SeriesStore, tenant: string, spec: string): number | null {
  const totals = store.cellsOf(tenant, spec, TOTAL_TYPE);
  if (totals.length === 0) return null;
  for (let i = totals.length - 1; i >= 0; i--) if (totals[i].final) return totals[i].start;
  return totals[totals.length - 1].start;
}

export function rankTop(store: SeriesStore, tenant: string, spec: string, metric: Metric, n: number): string[] {
  const ref = referenceWindow(store, tenant, spec);
  const additive = ADDITIVE_METRICS.includes(metric);
  const scored = store.typesOf(tenant, spec).map((t) => {
    const c = ref === null ? undefined : store.cell(tenant, spec, t, ref);
    const v = c ? project(c.merged, metric) : null;
    return { t, v: v ?? (additive ? 0 : null) };
  });
  scored.sort((a, b) => (a.v === b.v ? 0 : a.v === null ? 1 : b.v === null ? -1 : b.v - a.v) || (a.t < b.t ? -1 : a.t > b.t ? 1 : 0));
  return scored.slice(0, n).map((x) => x.t);
}

/** `__other__` of one window: null when the metric is not additive or the window is not retained. */
export function otherCell(store: SeriesStore, tenant: string, spec: string, metric: Metric, top: ReadonlySet<string>, start: number): WireCell | null {
  if (!ADDITIVE_METRICS.includes(metric)) return null;
  const total = store.cell(tenant, spec, TOTAL_TYPE, start);
  if (!total) return null;
  let v = 0;
  for (const t of store.typesOf(tenant, spec)) {
    if (top.has(t)) continue;
    const c = store.cell(tenant, spec, t, start);
    if (c) v += project(c.merged, metric) ?? 0;
  }
  return { key: cellKey(OTHER_TYPE, start), t: OTHER_TYPE, ws: start, v, f: total.final, dts: total.dataTs };
}

/** Every `__other__` cell (one per retained `__total__` window), oldest first. */
export function otherCells(store: SeriesStore, tenant: string, spec: string, metric: Metric, top: ReadonlySet<string>): WireCell[] {
  if (!ADDITIVE_METRICS.includes(metric)) return [];
  const out: WireCell[] = [];
  for (const t of store.cellsOf(tenant, spec, TOTAL_TYPE)) {
    const c = otherCell(store, tenant, spec, metric, top, t.start);
    if (c) out.push(c);
  }
  return out;
}

/** A snapshot of a top subscription: the cells of the top types (in top order, oldest first), then `__other__`. */
export function topSnapshot(store: SeriesStore, tenant: string, spec: string, metric: Metric, top: readonly string[]): WireCell[] {
  const data: WireCell[] = [];
  for (const t of top) for (const c of store.cellsOf(tenant, spec, t)) data.push(toWireCell(c, metric));
  return data.concat(otherCells(store, tenant, spec, metric, new Set(top)));
}

const typeOfKey = (key: string) => key.slice(0, key.lastIndexOf('|'));
const startOfKey = (key: string) => Number(key.slice(key.lastIndexOf('|') + 1));

export interface TopGroupState {
  tenant: string;
  spec: string;
  metric: Metric;
  top: number;
  lastTop: string[];
  dirty: Map<string, Cell>;
  removed: Set<string>;
}

/** One frame of a top group from its dirty state (which the caller clears). `top` set = the membership changed. */
export function flushTop(store: SeriesStore, g: TopGroupState): { data: WireCell[]; remove: string[]; top?: string[] } {
  const next = rankTop(store, g.tenant, g.spec, g.metric, g.top);
  const before = new Set(g.lastTop);
  const now = new Set(next);
  const changed = next.length !== g.lastTop.length || next.some((t) => !before.has(t));
  g.lastTop = next; // an order-only change is silent: the values say it
  const data: WireCell[] = [];
  const remove: string[] = [];
  const additive = ADDITIVE_METRICS.includes(g.metric);
  for (const c of g.dirty.values()) {
    if (c.type === TOTAL_TYPE) {
      if (changed || !additive) continue; // a change sends every __other__ cell below
      const o = otherCell(store, g.tenant, g.spec, g.metric, now, c.start);
      if (o) data.push(o);
    } else if (now.has(c.type) && (!changed || before.has(c.type))) data.push(toWireCell(c, g.metric));
  }
  for (const k of g.removed) {
    const t = typeOfKey(k);
    if (t === TOTAL_TYPE) {
      if (additive) remove.push(cellKey(OTHER_TYPE, startOfKey(k)));
    } else if (before.has(t)) remove.push(k); // the client has that type's cells (a type that entered: it never had)
  }
  if (!changed) return { data, remove };
  for (const t of next) if (!before.has(t)) for (const c of store.cellsOf(g.tenant, g.spec, t)) data.push(toWireCell(c, g.metric));
  for (const t of before) if (!now.has(t)) for (const c of store.cellsOf(g.tenant, g.spec, t)) remove.push(cellKey(t, c.start));
  data.push(...otherCells(store, g.tenant, g.spec, g.metric, now));
  return { data, remove, top: next };
}
