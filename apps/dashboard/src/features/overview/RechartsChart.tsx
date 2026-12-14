import { useMemo } from 'react';
import { CartesianGrid, Line, LineChart, ReferenceArea, ReferenceLine, Tooltip, XAxis, YAxis } from 'recharts';
import {
  chartProbe,
  INK,
  yTop,
  clockLabel,
  tickLabel,
  timeTicks,
  formatCount,
  lineColor,
  lineDash,
  lineWidth,
  type ChartProps,
} from './chartModel';

// The same throughput chart in SVG (Recharts), kept behind `?chart=svg` for ADR 0038 and experiment U8. Every store
// update re-renders the SVG tree through React; that is the difference being measured.

const TAIL = '~open';

export default function RechartsChart({ model, width, height, xAxis = true, name }: ChartProps) {
  const rows = useMemo(() => {
    const out = model.xs.map((x) => ({ x }) as Record<string, number | null>);
    const at = new Map(model.xs.map((x, i) => [x, i]));
    for (const l of model.lines) {
      l.ys.forEach((v, i) => {
        out[i]![l.type] = v;
      });
      for (const [t, v] of l.tail ?? []) {
        const i = at.get(t);
        if (i !== undefined) out[i]![l.type + TAIL] = v;
      }
    }
    return out;
  }, [model.xs, model.lines]);

  const top = yTop(model);
  const yTicks = [0, top / 2, top];
  const ticks = useMemo(
    () => timeTicks(model.x0, model.x1, width - 70, model.offsetMs),
    [model.x0, model.x1, width, model.offsetMs],
  );

  return (
    <div data-testid="recharts" data-chart={name} {...chartProbe(model)}>
      <LineChart width={width} height={height} data={rows} margin={{ top: 8, right: 12, bottom: 0, left: 0 }}>
        <CartesianGrid stroke={INK.grid} />
        <XAxis
          dataKey="x"
          hide={!xAxis}
          type="number"
          domain={[model.x0, model.x1]}
          allowDataOverflow
          ticks={ticks}
          tickFormatter={(t: number) => tickLabel(t, ticks, model.offsetMs)}
          stroke={INK.axis}
          tick={{ fontSize: 12 }}
        />
        <YAxis
          width={56}
          domain={[0, top]}
          ticks={yTicks}
          tickFormatter={formatCount}
          stroke={INK.axis}
          tick={{ fontSize: 12 }}
        />
        {model.markers
          ?.filter((k) => k.at >= model.x0 && k.at <= model.x1)
          .map((k) => (
            <ReferenceLine
              key={k.at}
              x={k.at}
              stroke={INK.marker}
              strokeDasharray="4 3"
              ifOverflow="hidden"
              label={
                model.markerLabels
                  ? { value: k.label, position: 'insideTopLeft', fill: INK.marker, fontSize: 12 }
                  : undefined
              }
            />
          ))}
        {model.gap && (
          <ReferenceArea
            x1={model.gap.from}
            x2={model.gap.to}
            fill={INK.gapFill}
            fillOpacity={1}
            stroke={INK.gapEdge}
            strokeDasharray="3 3"
            label={
              model.gap.label
                ? { value: model.gap.label, position: 'insideTopLeft', fill: INK.axis, fontSize: 12 }
                : undefined
            }
          />
        )}
        {model.lines.map((l) => (
          <Line
            key={l.type}
            dataKey={l.type}
            name={l.label}
            stroke={lineColor(l)}
            strokeWidth={lineWidth(l)}
            strokeDasharray={lineDash(l).join(' ') || undefined}
            dot={false}
            activeDot={{ r: 3.5 }}
            connectNulls={false}
            isAnimationActive={false}
          />
        ))}
        {model.lines.map((l) =>
          l.tail ? (
            <Line
              key={l.type + TAIL}
              dataKey={l.type + TAIL}
              legendType="none"
              tooltipType="none"
              stroke={lineColor(l)}
              strokeWidth={lineWidth(l)}
              strokeDasharray="4 4"
              dot={false}
              activeDot={false}
              connectNulls
              isAnimationActive={false}
            />
          ) : null,
        )}
        <Tooltip
          isAnimationActive={false}
          labelFormatter={(t) => clockLabel(Number(t), model.offsetMs)}
          formatter={(v) => formatCount(Number(v))}
          contentStyle={{ fontSize: 12, borderRadius: 8, borderColor: INK.gapEdge }}
        />
      </LineChart>
    </div>
  );
}
