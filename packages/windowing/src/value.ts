// The numeric payload field that the Stage 4 aggregates (sum, min, max) are computed over (S4-F2).
//
// ONE function, used by the raw sink (events_raw.value / has_value, so the SQL reference and Path A see it) and by
// the processor (Path B), so the golden tests compare like with like.
//
//   AGG_VALUE_FIELD   a dotted path into the payload object (default "value"; "metrics.latency_ms" for nesting)
//
// Rule: only a finite JSON number counts. A string ("12"), a boolean, null, a missing field, NaN or +/-Infinity
// gives { value: 0, hasValue: false }: the event is still COUNTED (cnt), but it does not move sum, min or max.
// Coercing "12" or treating missing as 0 would silently distort min and the average.

export const DEFAULT_VALUE_FIELD = 'value';

export interface ExtractedValue {
  value: number;
  hasValue: boolean;
}

const NO_VALUE: ExtractedValue = Object.freeze({ value: 0, hasValue: false }) as ExtractedValue;

/** Splits and validates a dotted path once (config time). Throws on an empty path or empty segment. */
export function parseValuePath(path: string): readonly string[] {
  const parts = path.split('.');
  if (path.trim() === '' || parts.some((p) => p === '')) throw new Error(`AGG_VALUE_FIELD "${path}" is not a dotted path like "value" or "metrics.latency_ms"`);
  return parts;
}

/** Reads the numeric value at `path` (a parsed path or a dotted string). Never throws. */
export function extractValue(payload: unknown, path: string | readonly string[] = DEFAULT_VALUE_FIELD): ExtractedValue {
  const parts = typeof path === 'string' ? parseValuePath(path) : path;
  let cur: unknown = payload;
  for (const p of parts) {
    if (cur === null || typeof cur !== 'object' || Array.isArray(cur)) return NO_VALUE;
    if (!Object.hasOwn(cur, p)) return NO_VALUE;
    cur = (cur as Record<string, unknown>)[p];
  }
  return typeof cur === 'number' && Number.isFinite(cur) ? { value: cur, hasValue: true } : NO_VALUE;
}
