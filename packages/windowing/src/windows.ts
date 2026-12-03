// The Stage 4 window specs and window assignment (S4-F2), shared by every aggregation path so they can be compared
// window by window: the SQL reference over events_raw, Path A (materialized views) and Path B (the processor).
//
// A window is [start, start + size), half-open, in UTC epoch milliseconds. start is a multiple of `slide`
// (epoch-aligned, so in UTC 1m and 1h windows start on the minute / hour). Tumbling: slide = size. Sliding: size is a
// multiple of slide, and an event belongs to exactly size / slide windows.

/** The three Stage 4 windows. A custom spec (PROCESSOR_WINDOWS) may use another name. */
export type WindowName = '1m' | '1h' | '5m_s1m';

export interface WindowSpec {
  name: string;
  sizeMs: number;
  slideMs: number;
}

export const WINDOW_SPECS: Readonly<Record<WindowName, WindowSpec>> = Object.freeze({
  '1m': { name: '1m', sizeMs: 60_000, slideMs: 60_000 },
  '1h': { name: '1h', sizeMs: 3_600_000, slideMs: 3_600_000 },
  '5m_s1m': { name: '5m_s1m', sizeMs: 300_000, slideMs: 60_000 },
});

export const WINDOW_NAMES = Object.keys(WINDOW_SPECS) as WindowName[];

/** The processor's default PROCESSOR_WINDOWS. */
export const DEFAULT_PROCESSOR_WINDOWS = '1m:60000:60000,1h:3600000:3600000,5m_s1m:300000:60000';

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

/**
 * Floor to a multiple of `size`, also correct for negative (pre-epoch) timestamps: ts - floorMod(ts, size).
 * (The PRD sketch's ts - ts % size is wrong below 0: -1 % 60000 is -1 in JavaScript, giving start 0 > ts.)
 */
export const alignDown = (ts: number, size: number) => ts - (((ts % size) + size) % size);

/** Start of the tumbling window of `size` that contains ts. */
export const windowStart = (ts: number, size: number) => alignDown(ts, size);

/**
 * Starts of every window of `spec` that contains ts, newest first: tumbling gives one; sliding gives
 * last = windowStart(ts, slide), last - slide, ... while start > ts - size (exactly size / slide of them).
 */
export function assignWindows(ts: number, spec: WindowSpec): number[] {
  const last = alignDown(ts, spec.slideMs);
  if (spec.slideMs === spec.sizeMs) return [last];
  const out: number[] = [];
  for (let s = last; s > ts - spec.sizeMs; s -= spec.slideMs) out.push(s);
  return out;
}

export function validateSpec(s: WindowSpec): WindowSpec {
  if (!/^[A-Za-z0-9_]{1,32}$/.test(s.name)) throw new Error(`window name "${s.name}": letters, digits and _ only (1-32)`);
  if (!Number.isInteger(s.sizeMs) || !Number.isInteger(s.slideMs) || s.sizeMs <= 0 || s.slideMs <= 0) throw new Error(`window ${s.name}: size and slide must be positive integers (ms)`);
  if (s.sizeMs % s.slideMs !== 0) throw new Error(`window ${s.name}: size ${s.sizeMs} is not a multiple of slide ${s.slideMs}`);
  if (s.slideMs % 1000 !== 0) throw new Error(`window ${s.name}: slide must be whole seconds (the SQL paths work in seconds)`);
  return s;
}

/** PROCESSOR_WINDOWS: "name:sizeMs:slideMs,...". Names must be unique. */
export function parseWindowSpecs(s: string = DEFAULT_PROCESSOR_WINDOWS): WindowSpec[] {
  const out: WindowSpec[] = [];
  for (const item of s.split(',').map((x) => x.trim()).filter(Boolean)) {
    const parts = item.split(':');
    if (parts.length !== 3) throw new Error(`PROCESSOR_WINDOWS: "${item}" is not name:sizeMs:slideMs`);
    const spec = validateSpec({ name: parts[0], sizeMs: Number(parts[1]), slideMs: Number(parts[2]) });
    if (out.some((o) => o.name === spec.name)) throw new Error(`PROCESSOR_WINDOWS: window "${spec.name}" twice`);
    out.push(spec);
  }
  if (out.length === 0) throw new Error('PROCESSOR_WINDOWS: no window');
  return out;
}
