import type { ThroughputLine } from './throughput';

// What a throughput chart draws, whatever the library (ADR 0038). Both adapters take this and nothing else, so a
// comparison of the two measures the chart, not the data path.

export interface ChartLine extends ThroughputLine {
  label: string;
  color: string;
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
  grid: '#d3dfda',
  axis: '#5e7277',
  gapFill: 'rgba(238, 243, 240, 0.85)',
  gapEdge: '#b6c8c1',
  font: '12px "IBM Plex Sans Variable", "IBM Plex Sans", system-ui, sans-serif',
} as const;

export const lineWidth = (l: ChartLine) => (l.kind === 'total' ? 2.75 : 1.75);
export const lineDash = (l: ChartLine): number[] => (l.kind === 'other' ? [2, 3] : []);

/** "14:05" on the viewer's clock. */
export function clockLabel(gatewayMs: number, offsetMs: number): string {
  const d = new Date(gatewayMs - offsetMs);
  return `${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}`;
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
