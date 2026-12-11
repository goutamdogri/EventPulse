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

import { combine } from '@eventpulse/rules';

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

export type ApplyOutcome = 'applied' | 'stale' | 'beyond_retention' | 'type_cap' | 'unknown_window';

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
      return m.value_cnt > 0 ? m.sum / m.value_cnt : null;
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
    return this.cellCount * CELL_BYTES + this.partialCount * PARTIAL_BYTES;
  }

  spec(name: string): SpecConfig | undefined {
    return this.specs.get(name);
  }

  apply(r: AggregateIn): ApplyOutcome {
    const spec = this.specs.get(r.window);
    if (!spec) return 'unknown_window';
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
        ts = { types: new Map(), truncated: false };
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
    return 'applied';
  }

  /** Retained cells of (tenant, spec, type), oldest first. */
  cellsOf(tenant: string, spec: string, type: string): Cell[] {
    const ring = this.data.get(`${tenant}\u0000${spec}`)?.types.get(type);
    if (!ring) return [];
    return [...ring.cells.values()].sort((a, b) => a.start - b.start);
  }

  /** Whether a type of (tenant, spec) was refused by the cardinality cap. */
  truncated(tenant: string, spec: string): boolean {
    return this.data.get(`${tenant}\u0000${spec}`)?.truncated ?? false;
  }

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
