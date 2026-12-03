// The golden event log (tests/stream/fixtures/golden-1.ndjson, written by src/gen-fixture.ts) and a NAIVE reference
// aggregation over it, written without packages/windowing (brute-force window starts, plain loops), so the engine is
// checked against an independent implementation.
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import type { AggRow } from '@eventpulse/agg-queries';
import type { SnapshotRow, WindowSpec } from '@eventpulse/windowing';

export interface GoldenEvent {
  event_id: string;
  tenant_id: string;
  type: string;
  occurred_at: string;
  received_at: string;
  payload: Record<string, unknown>;
}

export const GOLDEN_FILE = resolve(import.meta.dirname, '../fixtures/golden-1.ndjson');

export function loadGolden(file = GOLDEN_FILE): GoldenEvent[] {
  return readFileSync(file, 'utf8').split('\n').filter(Boolean).map((l) => JSON.parse(l) as GoldenEvent);
}

export interface NaiveRow {
  tenantId: string;
  type: string;
  window: string;
  windowStart: number;
  cnt: number;
  valueCnt: number;
  sum: number;
  min: number | null;
  max: number | null;
}

/** For every spec: every window [s, s + size) with s a multiple of slide that contains the event, by brute force. */
export function naiveAggregate(events: GoldenEvent[], specs: readonly WindowSpec[]): NaiveRow[] {
  const m = new Map<string, NaiveRow>();
  for (const e of events) {
    const ts = Date.parse(e.occurred_at);
    const v = e.payload.value;
    const has = typeof v === 'number' && Number.isFinite(v);
    for (const spec of specs) {
      // scan every multiple of the slide from well below ts to ts
      const first = Math.floor((ts - spec.sizeMs) / spec.slideMs) * spec.slideMs - spec.slideMs;
      for (let s = first; s <= ts; s += spec.slideMs) {
        if (!(s <= ts && ts < s + spec.sizeMs)) continue;
        const k = JSON.stringify([e.tenant_id, e.type, spec.name, s]);
        let r = m.get(k);
        if (!r) {
          r = { tenantId: e.tenant_id, type: e.type, window: spec.name, windowStart: s, cnt: 0, valueCnt: 0, sum: 0, min: null, max: null };
          m.set(k, r);
        }
        r.cnt++;
        if (has) {
          r.valueCnt++;
          r.sum += v as number;
          r.min = r.min === null ? (v as number) : Math.min(r.min, v as number);
          r.max = r.max === null ? (v as number) : Math.max(r.max, v as number);
        }
      }
    }
  }
  return [...m.values()];
}

/** Processor snapshot rows (already merged across partitions) of one tenant and window -> the compare tool's rows. */
export function snapshotToAggRows(rows: readonly SnapshotRow[]): AggRow[] {
  return rows.map((r) => ({
    type: r.type,
    windowStart: new Date(r.windowStart).toISOString(),
    cnt: r.cnt,
    valueCnt: r.valueCnt,
    sum: r.sum,
    min: r.min,
    max: r.max,
    maxReceivedAt: r.maxReceivedAt === null ? '' : new Date(r.maxReceivedAt).toISOString(),
  }));
}
