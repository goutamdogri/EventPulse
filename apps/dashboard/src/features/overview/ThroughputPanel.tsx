import { Profiler, Suspense, lazy, useMemo, useRef, useState, type ComponentType } from 'react';
import { TOTAL_TYPE } from '@eventpulse/realtime-protocol';
import { useAppSelector } from '../../app/hooks';
import { liveExtent } from '../../components/charts/liveExtent';
import { DataAge, useSeriesUi } from '../../components/status/DataAge';
import { StaleOverlay } from '../../components/status/StaleOverlay';
import { selectSeriesById } from '../series/selectors';
import { seriesKey } from '../series/seriesSlice';
import { cx } from '../../components/ui';
import {
  chartPerf,
  formatCount,
  lineDash,
  withFocus,
  type ChartLine,
  type ChartModel,
  type ChartProps,
} from './chartModel';
import { useElementSize } from './hooks';
import { OVERVIEW_TOTAL, SPAN_MS } from './specs';
import { labelOf, lastClosed, selectThroughput } from './throughput';
import { UplotChart } from './UplotChart';
import { useMarkers } from '../demo/useMarkers';

// Events per minute over the last hour, as two strips on one time axis: "All types" on top, the busiest types (and
// "Other types") below. One chart with the total in it would squash every type into its bottom fifth (one axis, a
// line several times larger than the rest), so the total gets its own strip. Canvas by default; `?chart=svg` swaps in
// the Recharts version (ADR 0038). The legend is HTML: identity is never colour alone.

const RechartsChart = lazy(() => import('./RechartsChart'));
const readSvgFlag = () => new URLSearchParams(window.location.search).get('chart') === 'svg';

const TOTAL = { sub: OVERVIEW_TOTAL.id, type: TOTAL_TYPE };
const STRIP_H = 104;
const MAIN_H = 300;

function onRender(_id: string, _phase: string, actualMs: number) {
  chartPerf.commits.push(actualMs);
  if (chartPerf.commits.length > 2_000) chartPerf.commits.splice(0, 1_000);
}

function Chart({ svg, ...p }: ChartProps & { svg: boolean }) {
  const Impl: ComponentType<ChartProps> = svg ? RechartsChart : UplotChart;
  return (
    <Profiler id={p.name ?? 'chart'} onRender={onRender}>
      <Suspense fallback={<div style={{ height: p.height }} />}>
        <Impl {...p} />
      </Suspense>
    </Profiler>
  );
}

function Swatch({ line }: { line: Pick<ChartLine, 'color' | 'kind' | 'muted'> }) {
  const dash = lineDash(line as ChartLine).join(' ') || undefined;
  return (
    <svg width="18" height="6" aria-hidden="true" className={cx('shrink-0', line.muted && 'opacity-40')}>
      <line
        x1="1"
        x2="17"
        y1="3"
        y2="3"
        stroke={line.color}
        strokeWidth={line.kind === 'total' ? 3 : 2}
        strokeDasharray={dash}
        strokeLinecap="round"
      />
    </svg>
  );
}

export function ThroughputPanel({
  colors,
  mainHeight = MAIN_H,
}: {
  colors: ReadonlyMap<string, string>;
  /** the types chart's height (video mode fits the whole demo on one 1080p screen) */
  mainHeight?: number;
}) {
  const data = useAppSelector(selectThroughput);
  const now = useAppSelector((s) => s.status.gatewayNow);
  const offsetMs = useAppSelector((s) => s.status.offsetMs);
  const total = useAppSelector((s) => selectSeriesById(s, seriesKey(TOTAL.sub, TOTAL.type)));
  const ui = useSeriesUi(TOTAL);
  const box = useRef<HTMLDivElement>(null);
  const { width } = useElementSize(box, { width: 800, height: mainHeight });
  const svg = useMemo(() => readSvgFlag(), []);
  // the legend brings a line forward: hover or keyboard focus previews it, a click keeps it until clicked again
  const [hovered, setHovered] = useState<string | null>(null);
  const [pinned, setPinned] = useState<string | null>(null);
  const focus = hovered ?? pinned;

  const lines = useMemo(
    () => data.lines.map((l): ChartLine => ({ ...l, label: labelOf(l.type), color: colors.get(l.type) ?? '' })),
    [data.lines, colors],
  );
  const gap = useMemo(
    () => (total && now ? liveExtent(total.t, total.v, total.dts || null, now, SPAN_MS, ui.state).gap : null),
    [total, now, ui.state],
  );
  const markers = useMarkers(SPAN_MS);
  const [totalModel, typesModel] = useMemo((): [ChartModel, ChartModel] => {
    const base = { x0: now - SPAN_MS, x1: now, xs: data.xs, gap, offsetMs, markers };
    return [
      { ...base, lines: lines.filter((l) => l.kind === 'total') },
      {
        ...base,
        gap: gap && { ...gap, label: null },
        markerLabels: true,
        lines: withFocus(
          lines.filter((l) => l.kind !== 'total'),
          focus,
        ),
      },
    ];
  }, [now, data.xs, lines, gap, offsetMs, markers, focus]);
  // the legend keeps the ranked order (the chart's order puts muted lines first, to draw them underneath)
  const muted = new Set(typesModel.lines.filter((l) => l.muted).map((l) => l.type));
  const typeLines = lines.filter((l) => l.kind !== 'total').map((l) => ({ ...l, muted: muted.has(l.type) }));
  const last = lastClosed(total);

  return (
    <section
      aria-labelledby="throughput-title"
      className="rounded-sheet border border-grid-strong/70 bg-sheet shadow-card p-5"
    >
      <div className="flex flex-wrap items-baseline justify-between gap-x-6 gap-y-1">
        <h2 id="throughput-title" className="font-display text-[17px] font-medium tracking-[-0.01em]">
          Events per minute
        </h2>
        <DataAge target={TOTAL} />
      </div>
      <p className="mt-0.5 text-sm text-graphite">
        The last hour. The current minute is dashed, drawn at its pace so far.
      </p>

      <StaleOverlay target={TOTAL} className="mt-4">
        <div ref={box} className="w-full min-w-0">
          {lines.length === 0 ? (
            <p className="grid h-72 place-items-center text-sm text-graphite">Waiting for the first minute of data.</p>
          ) : (
            <>
              <div className="flex flex-wrap items-baseline justify-between gap-x-4 text-sm">
                <span className="flex items-center gap-2 font-medium" data-type={TOTAL_TYPE}>
                  <Swatch line={{ color: colors.get(TOTAL_TYPE) ?? '', kind: 'total' }} />
                  {labelOf(TOTAL_TYPE)}
                </span>
                {last && (
                  <span className="text-graphite">
                    <span className="font-medium text-ink tabular-nums">{formatCount(last.v)}</span> in the last
                    complete minute
                  </span>
                )}
              </div>
              <Chart svg={svg} name="total" model={totalModel} width={width} height={STRIP_H} xAxis={false} />

              <ul aria-label="Lines" className="mt-5 flex flex-wrap gap-x-1 gap-y-0.5 text-sm">
                {typeLines.map((l) => (
                  <li key={l.type} data-type={l.type} data-color={l.color} data-muted={l.muted}>
                    <button
                      type="button"
                      aria-pressed={pinned === l.type}
                      onMouseEnter={() => setHovered(l.type)}
                      onMouseLeave={() => setHovered(null)}
                      onFocus={() => setHovered(l.type)}
                      onBlur={() => setHovered(null)}
                      onClick={() => setPinned((p) => (p === l.type ? null : l.type))}
                      className={cx(
                        'flex cursor-pointer items-center gap-2 rounded-field px-2 py-0.5 transition-colors',
                        l.muted ? 'text-graphite hover:text-ink' : 'text-ink',
                        pinned === l.type && 'bg-paper ring-1 ring-grid-strong',
                      )}
                    >
                      <Swatch line={l} />
                      {l.label}
                    </button>
                  </li>
                ))}
              </ul>
              <p className="mt-1 px-2 text-xs text-graphite">
                {pinned
                  ? `${labelOf(pinned)} is in front. Select it again to show the busiest types.`
                  : 'The four busiest types are in front. Point at a type, or select it, to bring its line forward.'}
              </p>
              <Chart svg={svg} name="types" model={typesModel} width={width} height={mainHeight} />
            </>
          )}
        </div>
      </StaleOverlay>
    </section>
  );
}
