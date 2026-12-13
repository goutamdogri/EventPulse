// Redux DevTools sanitizers: whatever reaches DevTools (and a state export from it) never carries a ticket or a key.
// The key is never in Redux to begin with; the ticket passes through RTK Query's mutation result.
const SECRET_FIELDS = new Set(['ticket', 'authorization', 'apiKey', 'api_key', 'key']);
export const REDACTED = '<redacted>';

export function redact<T>(value: T, depth = 0): T {
  if (depth > 12 || value === null || typeof value !== 'object') return value;
  if (Array.isArray(value)) return value.map((v) => redact(v, depth + 1)) as T;
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
    out[k] = SECRET_FIELDS.has(k) && typeof v === 'string' ? REDACTED : redact(v, depth + 1);
  }
  return out as T;
}

export const actionSanitizer = <A>(action: A): A => redact(action);
export const stateSanitizer = <S>(state: S): S => redact(state);
