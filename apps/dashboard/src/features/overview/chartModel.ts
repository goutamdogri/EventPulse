import type { ThroughputLine } from './throughput';

// What a throughput chart draws, whatever the library (ADR 0038). Both adapters take this and nothing else, so a
// comparison of the two measures the chart, not the data path.

export interface ChartLine extends ThroughputLine {
  label: string;
  color: string;
  /** drawn faded and thin, under the others: not one of the lines in focus */
  muted?: boolean;
}

/** How many of the busiest types are drawn in full colour when nothing is focused (more lines tangle, U8 aside). */
export const FOCUS_N = 4;

/**
 * Which lines are muted: with a focused type, every other type line; without one, all but the busiest FOCUS_N (the
 * lines come ranked). "All types" is never muted. Muted lines go first, so they are drawn underneath.
 */
export function withFocus(lines: readonly ChartLine[], focus: string | null): ChartLine[] {
  let rank = 0;
  const out = lines.map((l): ChartLine => {
    if (l.kind === 'total') return { ...l, muted: false };
    const r = l.kind === 'type' ? rank++ : Infinity;
    return { ...l, muted: focus !== null ? l.type !== focus : r >= FOCUS_N };
  });
  return [...out.filter((l) => l.muted), ...out.filter((l) => !l.muted)];
}

export interface ChartModel {
  /** visible x range, gateway ms: the last hour up to gateway-now */
  x0: number;
  x1: number;
  xs: number[];
  lines: ChartLine[];
  /** the time since the data stopped (the "no flat line" rule), labelled when it has a reason */
  gap: { from: number; to: number; label: string | null } | null;
  /** gateway ms -> the viewer's clock, for the axis labels */
  offsetMs: number;
  /** demo scenario phase changes (step 6): a vertical line each, labelled where there is room */
  markers?: readonly { at: number; label: string }[];
  /** draw the markers' labels (the main chart; the strip above it draws the lines only) */
  markerLabels?: boolean;
}

export interface ChartProps {
  model: ChartModel;
  width: number;
  height: number;
  /** time labels under the plot (the strip above the main chart shares its axis and leaves them out) */
  xAxis?: boolean;
  /** for tests and the perf tap */
  name?: string;
}

// The chart's ink, as hex: canvas cannot read CSS variables (kept equal to the @theme tokens in styles.css).
export const INK = {
  grid: '#efeeeb',
  axis: '#8a8a93',
  gapFill: 'rgba(243, 242, 239, 0.85)',
  gapEdge: '#e6e4e0',
  marker: '#6c4fd8',
  font: '12px "IBM Plex Sans Variable", "IBM Plex Sans", system-ui, sans-serif',
} as const;

export const lineWidth = (l: ChartLine) => (l.kind === 'total' ? 2.5 : l.muted ? 1.25 : 1.75);
/** A muted line keeps its own colour (the legend still names it), at about a third of its strength. */
export const lineColor = (l: Pick<ChartLine, 'color' | 'muted'>) =>
  l.muted && /^#[0-9a-f]{6}$/i.test(l.color) ? `${l.color}55` : l.color;
export const lineDash = (l: ChartLine): number[] => (l.kind === 'other' ? [2, 3] : []);

/**
 * Where each marker's label goes: right of its line when it fits before the next marker (or the plot's end), else left
 * of it when it fits after the previous one's label, else no label (line only), so close phases never overprint.
 * `x` in the units of `toX`.
 */
export function markerLayout(
  markers: readonly { at: number; label: string }[],
  toX: (t: number) => number,
  plotRight: number,
  textWidth: (s: string) => number,
  plotLeft = 0,
): { x: number; label: string | null; side: 'right' | 'left' }[] {
  const xs = markers.map((m) => toX(m.at));
  let taken = plotLeft; // the right end of the previous label (or line)
  return markers.map((m, i) => {
    const x = xs[i]!;
    const w = textWidth(m.label) + 4;
    if (w <= (xs[i + 1] ?? plotRight) - x - 10) {
      taken = x + 5 + w;
      return { x, label: m.label, side: 'right' as const };
    }
    if (w <= x - 10 - taken) {
      taken = x;
      return { x, label: m.label, side: 'left' as const };
    }
    taken = x;
    return { x, label: null, side: 'right' as const };
  });
}

/** "14:05" on the viewer's clock. */
export function clockLabel(gatewayMs: number, offsetMs: number): string {
  const d = new Date(gatewayMs - offsetMs);
  return `${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}`;
}

const MIN = 60_000;
const TICK_STEPS = [1, 5, 10, 15, 30, 60, 120, 180, 360, 720, 1440, 2880].map((m) => m * MIN);

/**
 * Time-axis ticks: the smallest round step that leaves about 90 px per label, on round values of the viewer's local
 * clock (with a +5:30 zone, hourly ticks read 06:00, not 05:30). Times are gateway ms; `offsetMs` maps them to the
 * viewer's clock.
 */
export function timeTicks(x0: number, x1: number, width: number, offsetMs: number): number[] {
  const most = Math.max(2, Math.floor(width / 90));
  const step = TICK_STEPS.find((s) => (x1 - x0) / s <= most) ?? TICK_STEPS[TICK_STEPS.length - 1]!;
  const zone = -new Date(x0 - offsetMs).getTimezoneOffset() * MIN; // local = UTC + zone
  const out: number[] = [];
  for (let t = Math.ceil((x0 - offsetMs + zone) / step) * step - zone + offsetMs; t <= x1; t += step) out.push(t);
  return out;
}

const dayLabel = new Intl.DateTimeFormat(undefined, { month: 'short', day: 'numeric' });
const weekdayTime = new Intl.DateTimeFormat(undefined, {
  weekday: 'short',
  hour: '2-digit',
  minute: '2-digit',
  hour12: false,
});

/** A point's time for the tooltip: with the weekday when the chart spans more than a day. */
export function pointLabel(t: number, m: Pick<ChartModel, 'x0' | 'x1' | 'offsetMs'>): string {
  return m.x1 - m.x0 > 20 * 60 * MIN ? weekdayTime.format(t - m.offsetMs) : clockLabel(t, m.offsetMs);
}

/** A tick's label: "14:05" within a day, "Mon 06:00" over days, "Dec 14" on day steps. */
export function tickLabel(t: number, ticks: readonly number[], offsetMs: number): string {
  const step = ticks.length > 1 ? ticks[1]! - ticks[0]! : 0;
  const span = ticks.length ? ticks[ticks.length - 1]! - ticks[0]! : 0;
  if (step >= 1440 * MIN) return dayLabel.format(t - offsetMs);
  if (span >= 20 * 60 * MIN) return weekdayTime.format(t - offsetMs);
  return clockLabel(t, offsetMs);
}

/** The y-axis top: the highest value (tails included) plus headroom, rounded up to 1, 2, 2.5 or 5 x 10^n. */
export function yTop(m: { lines: readonly Pick<ThroughputLine, 'ys' | 'tail'>[] }): number {
  let max = 0;
  for (const l of m.lines) {
    for (const v of l.ys) if (v !== null && v > max) max = v;
    for (const [, v] of l.tail ?? []) if (v > max) max = v;
  }
  const raw = Math.max(10, max * 1.08);
  const p = 10 ** Math.floor(Math.log10(raw));
  return ([1, 2, 2.5, 5, 10].find((k) => k * p >= raw) ?? 10) * p;
}

const fmt = new Intl.NumberFormat();
export const formatCount = (v: number) => fmt.format(Math.round(v));

/** Where the chart's commit and draw time go (ADR 0038's mock numbers): a debug tap, never Redux. */
export const chartPerf = {
  commits: [] as number[],
  draws: [] as number[],
  reset() {
    this.commits.length = 0;
    this.draws.length = 0;
  },
};
if (import.meta.env.DEV && typeof window !== 'undefined') {
  (window as unknown as { __chartPerf: typeof chartPerf }).__chartPerf = chartPerf;
}

/**
 * What a chart drew last, as data attributes on its host, for the e2e specs (a canvas has no DOM to read):
 * `data-last-x` the newest x any line reaches (gateway ms; while the data has stopped it must not follow the clock:
 * no flat line), `data-last-y` the first line's newest value (open window included), `data-gap` whether the "data
 * stopped" band is drawn.
 */
export function chartProbe(m: ChartModel): Record<'data-last-x' | 'data-last-y' | 'data-gap', string> {
  let x: number | null = null;
  let y: number | null = null;
  m.lines.forEach((l, li) => {
    let lx: number | null = null;
    let ly: number | null = null;
    const tail = l.tail?.[l.tail.length - 1];
    if (tail) [lx, ly] = tail;
    if (l.open)
      [lx, ly] = [Math.max(lx ?? 0, l.open.ws), l.open.count]; // the true count, not the pace
    else
      for (let i = l.ys.length - 1; i >= 0; i--)
        if (l.ys[i] !== null && l.ys[i] !== undefined) {
          lx = m.xs[i] ?? null;
          ly = l.ys[i]!;
          break;
        }
    if (lx !== null && (x === null || lx > x)) x = lx;
    if (li === 0) y = ly;
  });
  return {
    'data-last-x': x === null ? '' : String(x),
    'data-last-y': y === null ? '' : String(y),
    'data-gap': String(!!m.gap),
  };
}
