import { useEffect, useRef } from 'react';
import uPlot from 'uplot';
import 'uplot/dist/uPlot.min.css';
import {
  chartProbe,
  INK,
  chartPerf,
  markerLayout,
  pointLabel,
  tickLabel,
  timeTicks,
  formatCount,
  lineColor,
  lineDash,
  lineWidth,
  yTop,
  type ChartModel,
  type ChartProps,
} from './chartModel';

// The throughput chart on canvas (uPlot), the default (ADR 0038). React owns the container only: the plot is
// created once and fed with setData / setScale, so a store update is one canvas redraw, not a React tree.

const seriesShape = (m: ChartModel) => m.lines.map((l) => `${l.type}:${l.color}:${l.kind}:${!!l.muted}`).join('|');

function drawGap(u: uPlot, m: ChartModel) {
  const g = m.gap;
  if (!g) return;
  const ctx = u.ctx;
  const { top, height } = u.bbox;
  const x0 = u.valToPos(g.from, 'x', true);
  const x1 = u.valToPos(g.to, 'x', true);
  ctx.save();
  ctx.fillStyle = INK.gapFill;
  ctx.fillRect(x0, top, x1 - x0, height);
  ctx.strokeStyle = INK.gapEdge;
  ctx.setLineDash([3 * devicePixelRatio, 3 * devicePixelRatio]);
  ctx.lineWidth = devicePixelRatio;
  ctx.beginPath();
  ctx.moveTo(x0, top);
  ctx.lineTo(x0, top + height);
  ctx.stroke();
  if (g.label && x1 - x0 > 60 * devicePixelRatio) {
    ctx.fillStyle = INK.axis;
    ctx.font = INK.font.replace('12px', `${12 * devicePixelRatio}px`);
    ctx.textBaseline = 'top';
    ctx.fillText(g.label, x0 + 8 * devicePixelRatio, top + 8 * devicePixelRatio, x1 - x0 - 16 * devicePixelRatio);
  }
  ctx.restore();
}

/** Demo phase changes: a thin violet line each, the label at the top where it fits. */
function drawMarkers(u: uPlot, m: ChartModel) {
  const all = m.markers?.filter((k) => k.at >= m.x0 && k.at <= m.x1);
  if (!all?.length) return;
  const ctx = u.ctx;
  const dpr = devicePixelRatio;
  const { top, height, left, width } = u.bbox;
  ctx.save();
  ctx.font = INK.font.replace('12px', `${12 * dpr}px`);
  const placed = markerLayout(
    all,
    (t) => u.valToPos(t, 'x', true) / dpr,
    (left + width) / dpr,
    (s) => (m.markerLabels ? ctx.measureText(s).width / dpr : Infinity),
    left / dpr,
  );
  ctx.strokeStyle = INK.marker;
  ctx.fillStyle = INK.marker;
  ctx.lineWidth = dpr;
  ctx.setLineDash([4 * dpr, 3 * dpr]);
  ctx.textBaseline = 'top';
  for (const p of placed) {
    const x = Math.round(p.x * dpr) + 0.5;
    ctx.beginPath();
    ctx.moveTo(x, top);
    ctx.lineTo(x, top + height);
    ctx.stroke();
    if (p.label) {
      ctx.textAlign = p.side === 'left' ? 'right' : 'left';
      ctx.fillText(p.label, p.side === 'left' ? x - 5 * dpr : x + 5 * dpr, top + 4 * dpr);
    }
  }
  ctx.restore();
}

/** The open window, dashed: from the last closed point to the value so far. */
function drawTails(u: uPlot, m: ChartModel) {
  const ctx = u.ctx;
  ctx.save();
  ctx.beginPath();
  ctx.rect(u.bbox.left, u.bbox.top, u.bbox.width, u.bbox.height);
  ctx.clip();
  for (const l of m.lines) {
    if (!l.tail || l.tail.length < 2) continue;
    ctx.strokeStyle = lineColor(l);
    ctx.lineWidth = lineWidth(l) * devicePixelRatio;
    ctx.setLineDash([4 * devicePixelRatio, 4 * devicePixelRatio]);
    ctx.beginPath();
    l.tail.forEach(([t, v], i) => {
      const x = u.valToPos(t, 'x', true);
      const y = u.valToPos(v, 'y', true);
      if (i === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    });
    ctx.stroke();
  }
  ctx.restore();
}

function options(
  m: () => ChartModel,
  width: number,
  height: number,
  tip: HTMLDivElement,
  xAxis: boolean,
): uPlot.Options {
  const model = m();
  let drawStart = 0;
  return {
    width,
    height,
    legend: { show: false },
    cursor: { y: false, points: { size: 7, width: 2 }, drag: { x: false, y: false } },
    scales: {
      x: { time: false, range: () => [m().x0, m().x1] },
      y: { range: () => [0, yTop(m())] },
    },
    axes: [
      {
        show: xAxis,
        stroke: INK.axis,
        font: INK.font,
        grid: { show: false },
        ticks: { show: false },
        splits: (u, _i, min, max) => timeTicks(min, max, u.bbox.width / devicePixelRatio, m().offsetMs),
        values: (_u, splits) => splits.map((t) => tickLabel(t, splits, m().offsetMs)),
      },
      {
        stroke: INK.axis,
        font: INK.font,
        size: 56,
        grid: { stroke: INK.grid, width: 1, dash: [4, 4] },
        ticks: { show: false },
        values: (_u, splits) => splits.map(formatCount),
      },
    ],
    series: [
      {},
      ...model.lines.map((l): uPlot.Series => ({
        label: l.label,
        stroke: lineColor(l),
        width: lineWidth(l),
        paths: smooth,
        // the total gets a soft area under it, fading to nothing at the baseline
        fill: l.kind === 'total' ? (u) => areaFill(u, l.color) : undefined,
        dash: lineDash(l),
        points: { show: false },
        spanGaps: false,
      })),
    ],
    hooks: {
      drawClear: [
        () => {
          drawStart = performance.now();
        },
      ],
      drawAxes: [(u) => drawGap(u, m())],
      draw: [
        (u) => {
          drawTails(u, m());
          drawMarkers(u, m());
          chartPerf.draws.push(performance.now() - drawStart);
          if (chartPerf.draws.length > 2_000) chartPerf.draws.splice(0, 1_000);
        },
      ],
      setCursor: [
        (u) => {
          const i = u.cursor.idx;
          const cur = m();
          if (i === null || i === undefined || u.cursor.left === undefined || u.cursor.left < 0) {
            tip.hidden = true;
            return;
          }
          const t = cur.xs[i];
          if (t === undefined) return;
          const rows = cur.lines
            .map((l) => {
              const closed = l.ys[i] ?? null;
              const open = closed === null && l.open?.ws === t ? l.open : null;
              const text = closed !== null ? formatCount(closed) : open ? `${formatCount(open.count)} so far` : null;
              return text === null
                ? ''
                : `<div class="flex items-center gap-2"><span class="inline-block h-0.5 w-3 rounded-full" style="background:${l.color}"></span><span class="flex-1 truncate">${escapeHtml(l.label)}</span><span class="tabular-nums">${text}</span></div>`;
            })
            .join('');
          tip.innerHTML = `<div class="mb-1 text-graphite">${pointLabel(t, cur)}</div>${rows}`;
          tip.hidden = false;
          const left = u.cursor.left + u.bbox.left / devicePixelRatio;
          const flip = left > u.width - 220;
          tip.style.transform = `translate(${flip ? left - 212 : left + 12}px, 8px)`;
        },
      ],
    },
  };
}

const escapeHtml = (s: string) =>
  s.replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]!);

const smooth = uPlot.paths.spline?.();
function areaFill(u: uPlot, color: string): CanvasGradient | string {
  if (!/^#[0-9a-f]{6}$/i.test(color)) return 'transparent';
  const g = u.ctx.createLinearGradient?.(0, u.bbox.top, 0, u.bbox.top + u.bbox.height);
  if (!g) return `${color}14`; // a canvas without gradients (tests): a flat tint
  g.addColorStop(0, `${color}1f`);
  g.addColorStop(1, `${color}00`);
  return g;
}

export function UplotChart({ model, width, height, xAxis = true, name }: ChartProps) {
  const host = useRef<HTMLDivElement>(null);
  const tip = useRef<HTMLDivElement>(null);
  const plot = useRef<uPlot | null>(null);
  const shape = useRef('');
  const current = useRef(model);

  useEffect(() => {
    current.current = model;
    const data = [model.xs, ...model.lines.map((l) => l.ys)] as uPlot.AlignedData;
    const s = seriesShape(model);
    if (!plot.current || shape.current !== s) {
      plot.current?.destroy();
      shape.current = s;
      plot.current = new uPlot(
        options(() => current.current, width, height, tip.current!, xAxis),
        data,
        host.current!,
      );
      return;
    }
    plot.current.batch(() => {
      plot.current!.setData(data, false);
      plot.current!.setScale('x', { min: model.x0, max: model.x1 });
    });
  }, [model, width, height, xAxis]);

  useEffect(() => {
    plot.current?.setSize({ width, height });
  }, [width, height]);

  useEffect(
    () => () => {
      plot.current?.destroy();
      plot.current = null;
    },
    [],
  );

  return (
    <div className="relative" onMouseLeave={() => tip.current && (tip.current.hidden = true)}>
      <div ref={host} data-testid="uplot" data-chart={name} {...chartProbe(model)} />
      <div
        ref={tip}
        hidden
        role="tooltip"
        className="pointer-events-none absolute top-0 left-0 z-10 w-50 rounded-field border border-grid-strong bg-sheet/95 px-3 py-2 text-xs shadow-sm"
      />
    </div>
  );
}
