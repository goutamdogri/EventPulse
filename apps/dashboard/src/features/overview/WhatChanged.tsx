import { useMemo } from 'react';
import { shallowEqual } from 'react-redux';
import { useAppSelector } from '../../app/hooks';
import { LiveLine } from '../../components/charts/LiveLine';
import { Delta } from '../../components/ui';
import { exploreTypeHref } from '../explore/exploreUrl';
import { selectSeriesById } from '../series/selectors';
import { seriesKey } from '../series/seriesSlice';
import { formatCount } from './chartModel';
import { useThrottled } from './hooks';
import { movers, RECENT, type Mover } from './movers';
import { OVERVIEW_TOP, WINDOW_MS } from './specs';

// "What changed": the busiest types ranked by how much their last few minutes differ from the rest of the hour, each
// a link into Explore. Answers the first question of a dashboard ("is anything different?") before the charts do.

const SPARK_MS = 30 * 60_000;
const EMPTY: readonly string[] = [];

const sameMovers = (a: Mover[], b: Mover[]) =>
  a.length === b.length &&
  a.every((m, i) => m.type === b[i]!.type && Math.round(m.change * 200) === Math.round(b[i]!.change * 200));

export function WhatChanged({ colors }: { colors: ReadonlyMap<string, string> }) {
  const top = useAppSelector((s) => s.series.subs[OVERVIEW_TOP.id]?.top) ?? EMPTY;
  const series = useAppSelector(
    (s) => top.map((t) => selectSeriesById(s, seriesKey(OVERVIEW_TOP.id, t))),
    shallowEqual,
  );
  const now = useMemo(() => movers(series), [series]);
  // re-ranked at most every 2 s, so rows do not jump on every update
  const list = useThrottled(now, 2_000, sameMovers);

  return (
    <section
      aria-labelledby="changed-title"
      className="rounded-sheet border border-grid-strong/70 bg-sheet p-5 shadow-card"
    >
      <h2 id="changed-title" className="font-display text-[17px] font-medium tracking-[-0.01em]">
        What changed
      </h2>
      <p className="mt-0.5 text-sm text-graphite">The last {RECENT} minutes against the rest of the hour.</p>
      {list.length === 0 ? (
        <p className="mt-4 text-sm text-graphite">Comparisons start once there are 15 minutes of data.</p>
      ) : (
        <ul className="mt-3">
          {list.map((m) => {
            const color = colors.get(m.type) ?? '';
            return (
              <li key={m.type} className="border-t border-grid first:border-t-0">
                <a
                  href={exploreTypeHref(m.type)}
                  aria-label={`Explore ${m.type}`}
                  className="-mx-2 grid grid-cols-[minmax(0,1fr)_4.5rem_auto] items-center gap-3 rounded-field px-2 py-2.5 transition-colors hover:bg-paper"
                >
                  <span className="min-w-0">
                    <span className="flex items-center gap-2 truncate text-sm font-medium">
                      <span
                        aria-hidden="true"
                        className="h-0.5 w-3 shrink-0 rounded-full"
                        style={{ background: color }}
                      />
                      <span className="truncate">{m.type}</span>
                    </span>
                    <span className="mt-0.5 block text-xs text-graphite tabular-nums">
                      {formatCount(Math.round(m.recent))} a minute, was {formatCount(Math.round(m.base))}
                    </span>
                  </span>
                  <LiveLine
                    sub={OVERVIEW_TOP.id}
                    type={m.type}
                    spanMs={SPARK_MS}
                    color={color}
                    windowMs={WINDOW_MS}
                    compact
                    className="h-7"
                  />
                  <Delta value={m.change} className="justify-self-end" />
                </a>
              </li>
            );
          })}
        </ul>
      )}
    </section>
  );
}
