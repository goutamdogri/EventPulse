import { useMemo, useState } from 'react';
import type { WireUsage } from '@eventpulse/realtime-protocol';
import { formatCount, INK, markerLayout } from '../overview/chartModel';
import type { Marker } from './demoApi';

// A tenant's ingest per second (the `usage` channel, protocol §4.7) as stacked bars: accepted at the base, then
// refused for the rate limit (429), then refused for the payload. SVG: 120 bars once a second is little work, and
// each bar is its own hover target. A `null` second is a labelled gap, never a bar of 0.

export const USAGE_SERIES = [
  { key: 'accepted', label: 'Accepted', color: '#2f62d6' },
  { key: 'rate_limited', label: 'Rate limited (429)', color: '#e5702e' },
  { key: 'payload_rejected', label: 'Rejected payload', color: '#d9579a' },
] as const satisfies readonly { key: keyof WireUsage; label: string; color: string }[];

const PAD = { top: 22, right: 8, bottom: 22, left: 44 };
const UNAVAILABLE = 'usage unavailable';

export interface UsageChartProps {
  rows: readonly WireUsage[];
  windowS: number;
  /** gateway ms; the right edge is the start of the current second */
  now: number;
  markers?: readonly Marker[];
  width: number;
  height: number;
  /** what the chart is, for its accessible name */
  name: string;
  /** larger type (video mode) */
  large?: boolean;
}

const isNull = (r: WireUsage) => r.accepted === null && r.rate_limited === null && r.payload_rejected === null;
const total = (r: WireUsage) => (r.accepted ?? 0) + (r.rate_limited ?? 0) + (r.payload_rejected ?? 0);

function niceTop(max: number): number {
  const raw = Math.max(5, max * 1.08);
  const p = 10 ** Math.floor(Math.log10(raw));
  return ([1, 2, 2.5, 5, 10].find((k) => k * p >= raw) ?? 10) * p;
}

/** runs of consecutive `null` seconds, as [first ts, last ts] */
export function nullRuns(rows: readonly WireUsage[]): [number, number][] {
  const out: [number, number][] = [];
  for (const r of rows) {
    if (!isNull(r)) continue;
    const last = out[out.length - 1];
    if (last && r.ts - last[1] <= 1000) last[1] = r.ts;
    else out.push([r.ts, r.ts]);
  }
  return out;
}

const clock = new Intl.DateTimeFormat(undefined, {
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hour12: false,
});
const textWidth = (s: string, px: number) => s.length * px * 0.55;

export function UsageChart({ rows, windowS, now, markers, width, height, name, large }: UsageChartProps) {
  const [hover, setHover] = useState<WireUsage | null>(null);
  const font = large ? 16 : 12;
  const end = Math.floor(now / 1000) * 1000 + 1000; // the end of the current second
  const start = end - windowS * 1000;
  const plotW = Math.max(10, width - PAD.left - PAD.right);
  const plotH = Math.max(10, height - PAD.top - PAD.bottom);
  const x = (t: number) => PAD.left + ((t - start) / (end - start)) * plotW;
  const barW = plotW / windowS;
  const gapW = barW >= 6 ? 2 : barW >= 3 ? 1 : 0;

  const visible = useMemo(() => rows.filter((r) => r.ts >= start && r.ts < end), [rows, start, end]);
  const top = useMemo(() => niceTop(Math.max(0, ...visible.map(total))), [visible]);
  const y = (v: number) => PAD.top + plotH - (v / top) * plotH;
  const runs = useMemo(() => nullRuns(visible), [visible]);
  const marks = useMemo(() => {
    const inside = (markers ?? []).filter((m) => m.at >= start && m.at < end);
    return markerLayout(inside, x, PAD.left + plotW, (s) => textWidth(s, font), PAD.left);
    // eslint-disable-next-line react-hooks/exhaustive-deps -- x is derived from start, end and plotW
  }, [markers, start, end, plotW, font]);

  const sums = useMemo(() => {
    const s = { accepted: 0, rate_limited: 0, payload_rejected: 0 };
    for (const r of visible) for (const k of USAGE_SERIES) s[k.key] += r[k.key] ?? 0;
    return s;
  }, [visible]);
  const summary =
    `${name}: the last ${windowS} seconds. ` +
    USAGE_SERIES.map((k) => `${formatCount(sums[k.key])} ${k.label.toLowerCase()}`).join(', ') +
    (runs.length ? `. Usage unavailable for ${runs.reduce((n, [a, b]) => n + (b - a) / 1000 + 1, 0)} s.` : '.');

  const ticks = [0, top / 2, top];
  const xTicks: number[] = [];
  for (let s = 0; s <= windowS; s += windowS > 60 ? 30 : 15) xTicks.push(end - s * 1000);

  const onMove = (e: React.MouseEvent<HTMLDivElement>) => {
    const box = e.currentTarget.getBoundingClientRect();
    const px = ((e.clientX - box.left) / box.width) * width;
    const t = Math.floor((start + ((px - PAD.left) / plotW) * (end - start)) / 1000) * 1000;
    setHover(visible.find((r) => r.ts === t) ?? null);
  };

  return (
    // the hover layer: a mouse-only aid; the same numbers are in the readouts above and the chart's accessible name
    <div className="relative" onMouseMove={onMove} onMouseLeave={() => setHover(null)}>
      <svg
        // an inline SVG chart: role="img" with a summary as its name is the accessible pattern (no <img> to use)
        // eslint-disable-next-line jsx-a11y/prefer-tag-over-role
        role="img"
        aria-label={summary}
        width={width}
        height={height}
        viewBox={`0 0 ${width} ${height}`}
        className="block max-w-full"
      >
        <defs>
          <pattern id="usage-hatch" width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
            <line x1="0" y1="0" x2="0" y2="6" stroke={INK.gapEdge} strokeWidth="2" />
          </pattern>
        </defs>
        {ticks.map((v) => (
          <g key={v}>
            <line x1={PAD.left} x2={PAD.left + plotW} y1={y(v)} y2={y(v)} stroke={INK.grid} strokeWidth="1" />
            <text
              x={PAD.left - 6}
              y={y(v)}
              textAnchor="end"
              dominantBaseline="middle"
              fill={INK.axis}
              fontSize={font}
              className="tabular-nums"
            >
              {formatCount(v)}
            </text>
          </g>
        ))}
        {xTicks.map((t, i) => (
          <text key={t} x={x(t)} y={height - 4} textAnchor={i === 0 ? 'end' : 'middle'} fill={INK.axis} fontSize={font}>
            {i === 0 ? 'now' : `−${(end - t) / 1000} s`}
          </text>
        ))}

        {runs.map(([a, b]) => {
          const x0 = x(a);
          const w = x(b + 1000) - x0;
          return (
            <g key={a} data-testid="usage-gap">
              <rect x={x0} y={PAD.top} width={w} height={plotH} fill="url(#usage-hatch)" opacity="0.7" />
              <text
                x={x0 + w / 2}
                y={PAD.top + plotH / 2}
                textAnchor="middle"
                fill={INK.axis}
                fontSize={font}
                stroke="#fbfdfc"
                strokeWidth="4"
                paintOrder="stroke"
              >
                {UNAVAILABLE}
              </text>
            </g>
          );
        })}

        {visible.map((r) => {
          if (isNull(r)) return null;
          let base = 0;
          const x0 = x(r.ts) + gapW / 2;
          const w = Math.max(1, barW - gapW);
          return (
            <g key={r.key} data-ts={r.ts} opacity={hover && hover !== r ? 0.55 : 1}>
              {USAGE_SERIES.map((k) => {
                const v = r[k.key] ?? 0;
                if (v <= 0) return null;
                const y0 = y(base);
                base += v;
                const y1 = y(base);
                // a 1 px surface gap between stacked segments, when the segment is tall enough to keep it
                const sep = y0 - y1 > 3 && base !== v ? 1 : 0;
                return (
                  <rect
                    key={k.key}
                    data-series={k.key}
                    x={x0}
                    y={y1}
                    width={w}
                    height={Math.max(0.5, y0 - y1 - sep)}
                    fill={k.color}
                    rx={w >= 4 ? 1 : 0}
                  />
                );
              })}
            </g>
          );
        })}

        {marks.map((m) => (
          <g key={m.x} data-testid="usage-marker" data-x={m.x.toFixed(1)}>
            <line
              x1={m.x}
              x2={m.x}
              y1={PAD.top - 4}
              y2={PAD.top + plotH}
              stroke={INK.marker}
              strokeWidth="1.25"
              strokeDasharray="4 3"
            />
            {m.label && (
              <text
                x={m.side === 'left' ? m.x - 5 : m.x + 5}
                y={PAD.top - 8}
                textAnchor={m.side === 'left' ? 'end' : 'start'}
                fill={INK.marker}
                fontSize={font}
              >
                {m.label}
              </text>
            )}
          </g>
        ))}
      </svg>

      {hover && (
        <div
          className="pointer-events-none absolute top-2 rounded-field border border-grid-strong bg-sheet px-3 py-2 text-sm shadow-[0_1px_0_rgba(20,38,43,0.06)]"
          style={x(hover.ts) > width / 2 ? { right: width - x(hover.ts) + 10 } : { left: x(hover.ts) + barW + 10 }}
        >
          <div className="mb-1 text-graphite tabular-nums">{clock.format(hover.ts)}</div>
          {isNull(hover) ? (
            <div>Usage unavailable for this second.</div>
          ) : (
            USAGE_SERIES.map((k) => (
              <div key={k.key} className="flex items-center gap-2">
                <span aria-hidden="true" className="size-2 rounded-[2px]" style={{ background: k.color }} />
                <span className="flex-1 pr-4">{k.label}</span>
                <span className="font-medium tabular-nums">{formatCount(hover[k.key] ?? 0)}</span>
              </div>
            ))
          )}
        </div>
      )}
    </div>
  );
}
