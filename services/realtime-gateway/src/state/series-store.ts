// The gateway's state (plan step 2.3): the recent windows of every (tenant, window spec, event type), assembled from
// aggregates.out partials. Pure: no I/O, no timers; the source feeds it, the subscription index listens.
//
//   store[(tenant, spec)] -> Map<type, ring of cells by window_start>
//   cell = one tenant window: one partial per events.raw source partition (src_partition), each at its highest
//          version; merged = combine(partials) (the rule engine's merge, packages/rules); final = every partial final
//
// Apply rule: a record replaces its src_partition's partial only when its version is higher, so replays (warm-up,
// restarts), duplicates and reordering are harmless. The cell's version is the sum of its partials' versions:
// monotonic, and it moves whenever any partial moves.
//
// Retention per (tenant, spec, type): the newest window and RETAIN - 1 slides before it. A record older than that is
// dropped (it never resurrects an evicted window); a newer window evicts what falls out, and the eviction is reported
// so subscribers can drop the same keys. Cardinality: at most maxTypesPerTenant types per (tenant, spec).
//
// Step 7: `__total__` per (tenant, spec): one cell per window = the sum over every type's cell of that window,
// recomputed at merge time (after the type's change, reported as a change of type `__total__`). Its version is the sum
// of the type cells' versions (monotonic: type cells only grow, and none of a retained total window is evicted before
// it, since the total ring's newest window is the newest of all types). Not counted against the type cap. Records of a
// real type named `__total__` or `__other__` are dropped (reserved_type): the names belong to the synthetic series.

import { round6 } from '../core/wire.js';
import { combine } from '@eventpulse/rules';
import { OTHER_TYPE, TOTAL_TYPE } from '@eventpulse/realtime-protocol';

/** The aggregates.out-value record as decoded (schemas/aggregates, the fields the gateway uses). */
export interface AggregateIn {
  tenant_id: string;
  type: string;
  window: string;
  window_start: number;
  window_end: number;
  src_partition: number;
  cnt: number;
  value_cnt: number;
  sum_value: number;
  min_value: number | null;
  max_value: number | null;
  version: number;
  is_final: boolean;
  watermark_ms: number | null;
  emitted_at: number;
}

export interface Partial {
  version: number;
  cnt: number;
  value_cnt: number;
  sum_value: number;
  min_value: number | null;
  max_value: number | null;
  is_final: boolean;
  watermark_ms: number | null;
  emitted_at: number;
}

export interface Merged {
  cnt: number;
  value_cnt: number;
  sum: number;
  min: number | null;
  max: number | null;
}

export interface Cell {
  type: string;
  start: number;
  end: number;
  partials: Map<number, Partial>;
  merged: Merged;
  /** Every partial final. */
  final: boolean;
  /** Σ partial versions. */
  version: number;
  /** Newest emitted_at of any partial: how recent the processor's view of this window is. */
  dataTs: number;
  updatedAt: number;
}

export interface SpecConfig {
  name: string;
  slideMs: number;
  /** Windows kept per type. */
  retain: number;
}

/** What one apply() changed, for the subscription index. */
export interface CellChange {
  tenant: string;
  spec: string;
  type: string;
  cell: Cell;
  /** window_starts evicted by this apply (same tenant, spec and type). */
  removed: number[];
}

export type ApplyOutcome = 'applied' | 'stale' | 'beyond_retention' | 'type_cap' | 'unknown_window' | 'reserved_type';

export const METRICS_PROJECTED = ['count', 'value_count', 'sum', 'avg', 'min', 'max'] as const;
export type ProjectedMetric = (typeof METRICS_PROJECTED)[number];

/** The value a subscription sees (one function for snapshots and updates, WS and SSE). */
export function project(m: Merged, metric: ProjectedMetric): number | null {
  switch (metric) {
    case 'count':
      return m.cnt;
    case 'value_count':
      return m.value_cnt;
    case 'sum':
      return m.sum;
    case 'min':
      return m.min;
    case 'max':
      return m.max;
    case 'avg':
      return m.value_cnt > 0 ? round6(m.sum / m.value_cnt) : null; // step 9: no float noise on the wire
  }
}

/** Cell key on the wire: `<type>|<window_start>` (the start is the part after the LAST "|"). */
export const cellKey = (type: string, start: number) => `${type}|${start}`;

interface Ring {
  cells: Map<number, Cell>;
  newest: number;
}

interface TenantSpec {
  types: Map<string, Ring>;
  /** Step 7: `__total__` (sum over the types, per window). */
  total: Ring;
  /** A type was refused by the cap. */
  truncated: boolean;
}

/** Heap cost, for /debug/stats: measured (README "State and memory": 625 B with 1 partial, 849 with 3, 1297 with 6). */
const CELL_BYTES = 490;
const PARTIAL_BYTES = 135;

export class SeriesStore {
  private readonly data = new Map<string, TenantSpec>();
  private readonly specs: Map<string, SpecConfig>;
  private cellCount = 0;
  /** `__total__` cells (not in `cells`, which counts the cells of real types). */
  private totalCount = 0;
  private partialCount = 0;
  private readonly tenants = new Set<string>();
  readonly listeners: ((c: CellChange) => void)[] = [];

  constructor(
    specs: SpecConfig[],
    readonly maxTypesPerTenant = 200,
    private readonly now: () => number = Date.now,
  ) {
    this.specs = new Map(specs.map((s) => [s.name, s]));
  }

  onChange(fn: (c: CellChange) => void): void {
    this.listeners.push(fn);
  }

  get cells(): number {
    return this.cellCount;
  }

  get tenantCount(): number {
    return this.tenants.size;
  }

  approxBytes(): number {
    return (this.cellCount + this.totalCount) * CELL_BYTES + this.partialCount * PARTIAL_BYTES;
  }

  spec(name: string): SpecConfig | undefined {
    return this.specs.get(name);
  }

  apply(r: AggregateIn): ApplyOutcome {
    const spec = this.specs.get(r.window);
    if (!spec) return 'unknown_window';
    if (r.type === TOTAL_TYPE || r.type === OTHER_TYPE) return 'reserved_type';
    const tsKey = `${r.tenant_id}\u0000${r.window}`;
    let ts = this.data.get(tsKey);
    let ring = ts?.types.get(r.type);
    if (!ring) {
      if (ts && ts.types.size >= this.maxTypesPerTenant) {
        ts.truncated = true;
        return 'type_cap';
      }
      ring = { cells: new Map(), newest: r.window_start };
      if (!ts) {
        ts = { types: new Map(), total: { cells: new Map(), newest: r.window_start }, truncated: false };
        this.data.set(tsKey, ts);
        this.tenants.add(r.tenant_id);
      }
      ts.types.set(r.type, ring);
    }
    const oldestKept = (newest: number) => newest - (spec.retain - 1) * spec.slideMs;
    if (r.window_start < oldestKept(ring.newest)) return 'beyond_retention';

    let cell = ring.cells.get(r.window_start);
    const p = cell?.partials.get(r.src_partition);
    if (p && p.version >= r.version) return 'stale';
    if (!cell) {
      cell = { type: r.type, start: r.window_start, end: r.window_end, partials: new Map(), merged: { cnt: 0, value_cnt: 0, sum: 0, min: null, max: null }, final: false, version: 0, dataTs: 0, updatedAt: 0 };
      ring.cells.set(r.window_start, cell);
      this.cellCount++;
    }
    if (!p) this.partialCount++;
    cell.partials.set(r.src_partition, {
      version: r.version,
      cnt: r.cnt,
      value_cnt: r.value_cnt,
      sum_value: r.sum_value,
      min_value: r.min_value,
      max_value: r.max_value,
      is_final: r.is_final,
      watermark_ms: r.watermark_ms,
      emitted_at: r.emitted_at,
    });
    recompute(cell);
    cell.updatedAt = this.now();

    const removed: number[] = [];
    if (r.window_start > ring.newest) {
      ring.newest = r.window_start;
      const floor = oldestKept(ring.newest);
      for (const [start, c] of ring.cells) {
        if (start < floor) {
          ring.cells.delete(start);
          this.cellCount--;
          this.partialCount -= c.partials.size;
          removed.push(start);
        }
      }
      removed.sort((a, b) => a - b);
    }
    const change: CellChange = { tenant: r.tenant_id, spec: r.window, type: r.type, cell, removed };
    for (const l of this.listeners) l(change);
    const total = this.updateTotal(ts!, spec, r.window_start, cell.end);
    if (total) {
      const tc: CellChange = { tenant: r.tenant_id, spec: r.window, type: TOTAL_TYPE, cell: total.cell, removed: total.removed };
      for (const l of this.listeners) l(tc);
    }
    return 'applied';
  }

  /** Recomputes `__total__` of one window from the type cells; null when the window is beyond the total's retention. */
  private updateTotal(ts: TenantSpec, spec: SpecConfig, start: number, end: number): { cell: Cell; removed: number[] } | null {
    const ring = ts.total;
    const floor = (newest: number) => newest - (spec.retain - 1) * spec.slideMs;
    if (start < floor(ring.newest)) return null;
    let cell = ring.cells.get(start);
    if (!cell) {
      cell = { type: TOTAL_TYPE, start, end, partials: new Map(), merged: { cnt: 0, value_cnt: 0, sum: 0, min: null, max: null }, final: false, version: 0, dataTs: 0, updatedAt: 0 };
      ring.cells.set(start, cell);
      this.totalCount++;
    }
    const m: Merged = { cnt: 0, value_cnt: 0, sum: 0, min: null, max: null };
    let version = 0;
    let final = true;
    let dataTs = 0;
    let n = 0;
    for (const tr of ts.types.values()) {
      const c = tr.cells.get(start);
      if (!c) continue;
      n++;
      m.cnt += c.merged.cnt;
      m.value_cnt += c.merged.value_cnt;
      m.sum += c.merged.sum;
      if (c.merged.min !== null && (m.min === null || c.merged.min < m.min)) m.min = c.merged.min;
      if (c.merged.max !== null && (m.max === null || c.merged.max > m.max)) m.max = c.merged.max;
      version += c.version;
      if (!c.final) final = false;
      if (c.dataTs > dataTs) dataTs = c.dataTs;
    }
    cell.merged = m;
    cell.version = version;
    cell.final = n > 0 && final;
    cell.dataTs = dataTs;
    cell.updatedAt = this.now();
    const removed: number[] = [];
    if (start > ring.newest) {
      ring.newest = start;
      const f = floor(start);
      for (const st of ring.cells.keys()) {
        if (st < f) {
          ring.cells.delete(st);
          this.totalCount--;
          removed.push(st);
        }
      }
      removed.sort((a, b) => a - b);
    }
    return { cell, removed };
  }

  /** Retained cells of (tenant, spec, type), oldest first. */
  cellsOf(tenant: string, spec: string, type: string): Cell[] {
    const ts = this.data.get(`${tenant}\u0000${spec}`);
    const ring = type === TOTAL_TYPE ? ts?.total : ts?.types.get(type);
    if (!ring) return [];
    return [...ring.cells.values()].sort((a, b) => a.start - b.start);
  }

  /** Whether a type of (tenant, spec) was refused by the cardinality cap. */
  truncated(tenant: string, spec: string): boolean {
    return this.data.get(`${tenant}\u0000${spec}`)?.truncated ?? false;
  }

  /** The cell of one window of one type (or `__total__`), if retained. */
  cell(tenant: string, spec: string, type: string, start: number): Cell | undefined {
    const ts = this.data.get(`${tenant}\u0000${spec}`);
    return (type === TOTAL_TYPE ? ts?.total : ts?.types.get(type))?.cells.get(start);
  }

  /** Real types of (tenant, spec), without `__total__`. */
  typesOf(tenant: string, spec: string): string[] {
    return [...(this.data.get(`${tenant}\u0000${spec}`)?.types.keys() ?? [])];
  }
}

function recompute(cell: Cell): void {
  const t = combine(cell.partials.values());
  cell.merged = { cnt: t.cnt, value_cnt: t.value_cnt, sum: t.sum_value, min: t.min_value, max: t.max_value };
  let version = 0;
  let final = cell.partials.size > 0;
  let dataTs = 0;
  for (const p of cell.partials.values()) {
    version += p.version;
    if (!p.is_final) final = false;
    if (p.emitted_at > dataTs) dataTs = p.emitted_at;
  }
  cell.version = version;
  cell.final = final;
  cell.dataTs = dataTs;
}
