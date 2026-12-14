import { OTHER_TYPE, TOTAL_TYPE } from '@eventpulse/realtime-protocol';
import { useAppSelector } from '../../app/hooks';
import { LiveLine } from '../../components/charts/LiveLine';
import { cx } from '../../components/ui';
import { exploreTypeHref } from '../explore/exploreUrl';
import { selectSeriesById } from '../series/selectors';
import { seriesKey } from '../series/seriesSlice';
import { formatCount } from './chartModel';
import { useThrottled, sameList } from './hooks';
import { OVERVIEW_TOP, OVERVIEW_TOTAL, WINDOW_MS } from './specs';
import { labelOf, lastClosed } from './throughput';

// The busiest types in rank order, with the last complete minute, a 30-minute sparkline and the share of all events.
// Rows are keyed by type and reorder at most once a second, so the table does not jump on every store update.

const SPARK_MS = 30 * 60_000;

function Row({
  sub,
  type,
  color,
  totalAt,
}: {
  sub: string;
  type: string;
  color: string;
  totalAt: Map<number, number>;
}) {
  const s = useAppSelector((st) => selectSeriesById(st, seriesKey(sub, type)));
  const last = lastClosed(s);
  const total = last ? totalAt.get(last.ws) : undefined;
  const share = last && total ? last.v / total : null;
  const isTotal = type === TOTAL_TYPE;
  return (
    <tr data-type={type} className="border-t border-grid transition-colors hover:bg-paper/60">
      <th scope="row" className={cx('truncate py-2.5 pr-4 text-left', isTotal ? 'font-medium' : 'font-normal')}>
        <span
          aria-hidden="true"
          className="mr-2.5 inline-block h-0.5 w-3 rounded-full align-middle"
          style={{ background: color }}
        />
        {type === OTHER_TYPE ? (
          labelOf(type)
        ) : (
          // into Explore for this type over the last hour (All types: the busiest types)
          <a
            href={exploreTypeHref(isTotal ? undefined : type)}
            className="underline-offset-3 hover:text-pen-deep hover:underline"
          >
            {labelOf(type)}
          </a>
        )}
      </th>
      {/* data-ws / data-v: the exact window and count, for the e2e consistency spec (the text is abbreviated) */}
      <td
        className="py-2.5 pr-4 text-right tabular-nums"
        data-testid="last-minute"
        data-ws={last?.ws}
        data-v={last?.v ?? undefined}
      >
        {last ? formatCount(last.v) : '–'}
      </td>
      <td aria-label={`${labelOf(type)}, last 30 minutes`} className="hidden w-40 py-1.5 pr-4 sm:table-cell">
        <LiveLine sub={sub} type={type} spanMs={SPARK_MS} color={color} windowMs={WINDOW_MS} compact className="h-7" />
      </td>
      <td className="py-2.5 text-right">
        {isTotal ? (
          <span className="text-graphite tabular-nums">100%</span>
        ) : share === null ? (
          '–'
        ) : (
          <span className="flex items-center justify-end gap-2.5">
            <span aria-hidden="true" className="hidden h-1.5 w-16 overflow-hidden rounded-full bg-paper md:block">
              <span
                className="block h-full rounded-full"
                style={{ width: `${Math.min(100, share * 100)}%`, background: color }}
              />
            </span>
            <span className="w-11 tabular-nums">{(share * 100).toFixed(share < 0.1 ? 1 : 0)}%</span>
          </span>
        )}
      </td>
    </tr>
  );
}

export function TopTypesTable({ colors }: { colors: ReadonlyMap<string, string> }) {
  const top = useAppSelector((s) => s.series.subs[OVERVIEW_TOP.id]?.top);
  const hasOther = useAppSelector((s) => !!selectSeriesById(s, seriesKey(OVERVIEW_TOP.id, OTHER_TYPE)));
  const total = useAppSelector((s) => selectSeriesById(s, seriesKey(OVERVIEW_TOTAL.id, TOTAL_TYPE)));
  const order = useThrottled<readonly string[]>(top ?? EMPTY, 1_000, sameList);
  const totalAt = new Map((total?.t ?? []).map((t, i) => [t, total!.v[i] ?? 0]));

  return (
    <section
      aria-labelledby="top-title"
      className="rounded-sheet border border-grid-strong/70 bg-sheet shadow-card p-5"
    >
      <h2 id="top-title" className="font-display text-[17px] font-medium tracking-[-0.01em]">
        Busiest types
      </h2>
      <p className="mt-0.5 text-sm text-graphite">Ranked by the last complete minute.</p>
      <table className="mt-3 w-full table-fixed text-sm">
        <thead className="text-graphite">
          <tr>
            <th scope="col" className="py-2 pr-4 text-left font-normal">
              Type
            </th>
            <th scope="col" className="w-28 py-2 pr-4 text-right font-normal">
              Last minute
            </th>
            <th scope="col" className="hidden w-40 py-2 pr-4 text-left font-normal sm:table-cell">
              Last 30 min
            </th>
            <th scope="col" className="w-32 py-2 text-right font-normal">
              Share
            </th>
          </tr>
        </thead>
        <tbody>
          {order.map((t) => (
            <Row key={t} sub={OVERVIEW_TOP.id} type={t} color={colors.get(t) ?? ''} totalAt={totalAt} />
          ))}
          {hasOther && (
            <Row sub={OVERVIEW_TOP.id} type={OTHER_TYPE} color={colors.get(OTHER_TYPE) ?? ''} totalAt={totalAt} />
          )}
          {total && (
            <Row sub={OVERVIEW_TOTAL.id} type={TOTAL_TYPE} color={colors.get(TOTAL_TYPE) ?? ''} totalAt={totalAt} />
          )}
        </tbody>
      </table>
    </section>
  );
}

const EMPTY: readonly string[] = [];
