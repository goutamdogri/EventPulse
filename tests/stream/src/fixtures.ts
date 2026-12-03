// Deterministic event fixtures for the Stage 4 stream suite (S4-F7 now; the processor's golden and property tests
// in steps 3+ reuse it).
//
// - Seeded (mulberry32): the same seed always gives the same events, ids included, so a failure is reproducible.
// - Values are multiples of 0.25 (exactly representable in binary floating point, and their sums too while they stay
//   below 2^50), so sums are EXACT whatever the order of addition, and the paths can be compared with tolerance 0.
// - A share of the events carries no numeric value (payload without the field, or a string), so has_value = 0 is
//   always exercised.
// - Times spread over a range you choose (default: 23:00 to 01:00 UTC across midnight, so minute, hour and day
//   boundaries are crossed).

import { chDateTime64 } from '@eventpulse/clickhouse';
import { extractValue } from '@eventpulse/windowing';

export function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/** A UUID v4 from the seeded generator (reproducible ids). */
export function seededUuid(rand: () => number): string {
  const h = Array.from({ length: 32 }, () => Math.floor(rand() * 16).toString(16));
  h[12] = '4';
  h[16] = ((parseInt(h[16], 16) & 0x3) | 0x8).toString(16);
  const s = h.join('');
  return `${s.slice(0, 8)}-${s.slice(8, 12)}-${s.slice(12, 16)}-${s.slice(16, 20)}-${s.slice(20)}`;
}

export interface FixtureEvent {
  eventId: string;
  tenantId: string;
  type: string;
  /** Epoch ms, UTC. */
  occurredAtMs: number;
  receivedAtMs: number;
  payload: Record<string, unknown>;
}

export interface FixtureOptions {
  seed?: number;
  tenant: string;
  n: number;
  types?: string[];
  fromMs?: number;
  toMs?: number;
  /** Share of events without a numeric value (default 0.15). */
  noValueShare?: number;
}

export const DEFAULT_FROM_MS = Date.UTC(2026, 10, 27, 23, 0, 0);
export const DEFAULT_TO_MS = Date.UTC(2026, 10, 28, 1, 0, 0);

export function generateEvents(o: FixtureOptions): FixtureEvent[] {
  const rand = mulberry32(o.seed ?? 1);
  const types = o.types ?? ['click', 'page.view', 'purchase'];
  const from = o.fromMs ?? DEFAULT_FROM_MS;
  const to = o.toMs ?? DEFAULT_TO_MS;
  const noValue = o.noValueShare ?? 0.15;
  const out: FixtureEvent[] = [];
  for (let i = 0; i < o.n; i++) {
    const occurredAtMs = from + Math.floor(rand() * (to - from));
    const r = rand();
    // multiples of 0.25 in [-25, 250): negative values exercise min
    const payload: Record<string, unknown> = r < noValue ? (r < noValue / 2 ? { i } : { i, value: 'n/a' }) : { i, value: (Math.floor(rand() * 1100) - 100) / 4 };
    out.push({
      eventId: seededUuid(rand),
      tenantId: o.tenant,
      type: types[Math.floor(rand() * types.length)],
      occurredAtMs,
      receivedAtMs: occurredAtMs + Math.floor(rand() * 5_000),
      payload,
    });
  }
  return out;
}

/** The events_raw row the raw sink would write for this event (same mapping: packages/windowing extractValue). */
export function toRawRow(e: FixtureEvent, offset = 0) {
  const v = extractValue(e.payload, 'value');
  return {
    tenant_id: e.tenantId,
    event_id: e.eventId,
    type: e.type,
    occurred_at: chDateTime64(e.occurredAtMs),
    received_at: chDateTime64(e.receivedAtMs),
    schema_version: 1,
    value: v.value,
    has_value: v.hasValue ? 1 : 0,
    source: null,
    payload: JSON.stringify(e.payload),
    kafka_partition: 0,
    kafka_offset: String(offset),
  };
}

/** Event at an exact time (boundary tests). */
export function eventAt(tenant: string, type: string, iso: string, value: number | null, id: string): FixtureEvent {
  const t = Date.parse(iso);
  if (!Number.isFinite(t)) throw new Error(`bad time ${iso}`);
  return { eventId: id, tenantId: tenant, type, occurredAtMs: t, receivedAtMs: t + 1000, payload: value === null ? {} : { value } };
}
