// The Stage 4 window specs (S4-F2), shared by every aggregation path so they can be compared window by window:
// the SQL reference over events_raw, Path A (materialized views) and Path B (the processor).
//
// A window is [start, start + size) in UTC epoch milliseconds. start is a multiple of `slide` (epoch-aligned, so
// in UTC 1m and 1h windows start on the minute / hour). Tumbling: slide = size. Sliding: size is a multiple of
// slide, and an event belongs to size / slide windows.
//
// Step 2 (S4-F7) ships the specs; window assignment, watermarks and timers come with the processor (step 3+).

export type WindowName = '1m' | '1h' | '5m_s1m';

export interface WindowSpec {
  name: WindowName;
  sizeMs: number;
  slideMs: number;
}

export const WINDOW_SPECS: Readonly<Record<WindowName, WindowSpec>> = Object.freeze({
  '1m': { name: '1m', sizeMs: 60_000, slideMs: 60_000 },
  '1h': { name: '1h', sizeMs: 3_600_000, slideMs: 3_600_000 },
  '5m_s1m': { name: '5m_s1m', sizeMs: 300_000, slideMs: 60_000 },
});

export const WINDOW_NAMES = Object.keys(WINDOW_SPECS) as WindowName[];

/** Aliases accepted from people (CLI flags): "5m" is the 5-minute window sliding by 1 minute. */
const ALIASES: Readonly<Record<string, WindowName>> = { '5m': '5m_s1m' };

export function windowSpec(name: string): WindowSpec {
  const n = (ALIASES[name] ?? name) as WindowName;
  const s = WINDOW_SPECS[n];
  if (!s) throw new Error(`unknown window "${name}" (known: ${WINDOW_NAMES.join(', ')}, or 5m)`);
  return s;
}

export const isTumbling = (s: WindowSpec) => s.slideMs === s.sizeMs;

/** Windows per event: 1 for tumbling, size / slide for sliding. */
export const windowsPerEvent = (s: WindowSpec) => s.sizeMs / s.slideMs;

/** Floor to a multiple of `size` (also correct for negative timestamps). */
export const alignDown = (ts: number, size: number) => ts - (((ts % size) + size) % size);

export function validateSpec(s: WindowSpec): WindowSpec {
  if (!Number.isInteger(s.sizeMs) || !Number.isInteger(s.slideMs) || s.sizeMs <= 0 || s.slideMs <= 0) throw new Error(`window ${s.name}: size and slide must be positive integers (ms)`);
  if (s.sizeMs % s.slideMs !== 0) throw new Error(`window ${s.name}: size ${s.sizeMs} is not a multiple of slide ${s.slideMs}`);
  if (s.slideMs % 1000 !== 0) throw new Error(`window ${s.name}: slide must be whole seconds (the SQL paths work in seconds)`);
  return s;
}
