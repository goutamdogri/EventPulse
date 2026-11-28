// The aggregate of one window (S4-F2): count, count of numeric values, sum, min, max, the latest receipt time, and the
// number of contributions (accepted events). Pure, immutable-style helpers on a small mutable record.
//
//   cnt            every event of the window
//   valueCnt       events whose value field is a finite number (has_value = 1)
//   sum/min/max    over those only; min = +Infinity and max = -Infinity while valueCnt = 0, serialized as null
//   maxReceivedAt  latest API receipt time (ms) of the window's events: the freshness input (S4-F8)
//   contributions  accepted events (= cnt until step 6 adds dedup, where a duplicate is not a contribution); the
//                  deterministic output version of step 5 is derived from it
//
// merge() is associative and commutative (property tested), so partial aggregates (per partition, per batch, per
// state row) can be combined in any order: the same rule Path A relies on in ClickHouse.

export interface Agg {
  cnt: number;
  valueCnt: number;
  sum: number;
  min: number;
  max: number;
  maxReceivedAt: number;
  contributions: number;
}

export const emptyAgg = (): Agg => ({ cnt: 0, valueCnt: 0, sum: 0, min: Infinity, max: -Infinity, maxReceivedAt: -Infinity, contributions: 0 });

/** Add one event in place; returns the same object. */
export function addEvent(a: Agg, value: number, hasValue: boolean, receivedAtMs: number): Agg {
  a.cnt++;
  a.contributions++;
  if (hasValue) {
    a.valueCnt++;
    a.sum += value;
    if (value < a.min) a.min = value;
    if (value > a.max) a.max = value;
  }
  if (receivedAtMs > a.maxReceivedAt) a.maxReceivedAt = receivedAtMs;
  return a;
}

/** A new aggregate combining a and b (neither is changed). */
export function mergeAgg(a: Agg, b: Agg): Agg {
  return {
    cnt: a.cnt + b.cnt,
    valueCnt: a.valueCnt + b.valueCnt,
    sum: a.sum + b.sum,
    min: Math.min(a.min, b.min),
    max: Math.max(a.max, b.max),
    maxReceivedAt: Math.max(a.maxReceivedAt, b.maxReceivedAt),
    contributions: a.contributions + b.contributions,
  };
}

/** The serializable form (JSON, Avro, ClickHouse): no Infinity; min / max / maxReceivedAt null when absent. */
export interface AggOut {
  cnt: number;
  valueCnt: number;
  sum: number;
  min: number | null;
  max: number | null;
  maxReceivedAt: number | null;
  contributions: number;
}

export function aggOut(a: Agg): AggOut {
  return {
    cnt: a.cnt,
    valueCnt: a.valueCnt,
    sum: a.sum,
    min: a.valueCnt === 0 ? null : a.min,
    max: a.valueCnt === 0 ? null : a.max,
    maxReceivedAt: Number.isFinite(a.maxReceivedAt) ? a.maxReceivedAt : null,
    contributions: a.contributions,
  };
}

export function aggIn(o: AggOut): Agg {
  return {
    cnt: o.cnt,
    valueCnt: o.valueCnt,
    sum: o.sum,
    min: o.min ?? Infinity,
    max: o.max ?? -Infinity,
    maxReceivedAt: o.maxReceivedAt ?? -Infinity,
    contributions: o.contributions,
  };
}
