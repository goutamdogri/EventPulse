import type { ReactNode } from 'react';
import { FRESHNESS_SLO_S, TOTAL_TYPE } from '@eventpulse/realtime-protocol';
import { useAppSelector } from '../../app/hooks';
import { formatAge } from '../../components/status/format';
import { Delta, cx } from '../../components/ui';
import { selectFiringAlerts } from '../alerts/alertsSlice';
import { exploreTypeHref } from '../explore/exploreUrl';
import { selectSeriesById } from '../series/selectors';
import { seriesKey, type Series } from '../series/seriesSlice';
import { formatCount } from './chartModel';
import { STATUS_POLL_MS, useGetRealtimeStatusQuery } from './overviewApi';
import { OVERVIEW_TOP, OVERVIEW_TOTAL } from './specs';
import { isOpen, labelOf } from './throughput';

// The Overview's headline row: four cards, each one number with its change and a small picture of where it came from.
// Everything here is read from data the Overview already has (the two subscriptions, the status poll, live alerts).

const BARS = 30;

/** The last `n` closed one-minute values of a series, oldest first (the open minute is still filling: left out). */
export function closedValues(s: Pick<Series, 't' | 'v' | 'dts'> | undefined, n = BARS): (number | null)[] {
  if (!s) return [];
  const out: (number | null)[] = [];
  for (let i = s.t.length - 1; i >= 0 && out.length < n; i--) if (!isOpen(s, s.t[i]!)) out.push(s.v[i] ?? null);
  return out.reverse();
}

/** The newest value against the average of the ones before it: +0.04 is 4% above. Null without enough history. */
export function changeOf(values: readonly (number | null)[]): number | null {
  const last = values.at(-1);
  const before = values.slice(0, -1).filter((v): v is number => v !== null);
  if (last === null || last === undefined || before.length < 3) return null;
  const mean = before.reduce((a, b) => a + b, 0) / before.length;
  return mean > 0 ? last / mean - 1 : null;
}

/** Thin bars from the baseline; the newest one in the accent, the rest a tint of it. */
function MiniBars({ values, label }: { values: readonly (number | null)[]; label: string }) {
  const max = Math.max(1, ...values.map((v) => v ?? 0));
  return (
    // eslint-disable-next-line jsx-a11y/prefer-tag-over-role -- bars made of boxes, named as one picture
    <div role="img" aria-label={label} className="flex h-12 items-end gap-[3px]">
      {Array.from({ length: BARS }, (_, i) => {
        const v = values[values.length - BARS + i];
        const last = i === BARS - 1;
        return (
          <span
            key={i}
            className={cx(
              'min-h-[3px] flex-1 rounded-full',
              v === undefined || v === null ? 'bg-grid' : last ? 'bg-pen' : 'bg-pen/25',
            )}
            style={{ height: v === undefined || v === null ? '3px' : `${Math.max(6, (v / max) * 100)}%` }}
          />
        );
      })}
    </div>
  );
}

function Card({
  title,
  icon,
  value,
  aside,
  children,
}: {
  title: string;
  icon: ReactNode;
  value: ReactNode;
  aside?: ReactNode;
  children?: ReactNode;
}) {
  return (
    <section className="flex min-w-0 flex-col rounded-sheet border border-grid-strong/70 bg-sheet p-5 shadow-card">
      <h2 className="flex items-center gap-2.5 text-sm text-graphite">
        <span className="grid size-8 shrink-0 place-items-center rounded-full border border-grid-strong text-ink">
          <svg
            aria-hidden="true"
            viewBox="0 0 20 20"
            className="size-4"
            fill="none"
            stroke="currentColor"
            strokeWidth="1.5"
            strokeLinecap="round"
            strokeLinejoin="round"
          >
            {icon}
          </svg>
        </span>
        {title}
      </h2>
      <div className="mt-4 flex flex-wrap items-center gap-x-3 gap-y-1">
        <span className="font-display text-[2.1rem]/none font-normal tracking-[-0.03em] tabular-nums">{value}</span>
        {aside}
      </div>
      <div className="mt-auto pt-4">{children}</div>
    </section>
  );
}

export function KpiCards() {
  const total = useAppSelector((s) => selectSeriesById(s, seriesKey(OVERVIEW_TOTAL.id, TOTAL_TYPE)));
  const lead = useAppSelector((s) => s.series.subs[OVERVIEW_TOP.id]?.top?.[0]);
  const leadSeries = useAppSelector((s) => (lead ? selectSeriesById(s, seriesKey(OVERVIEW_TOP.id, lead)) : undefined));
  const firing = useAppSelector(selectFiringAlerts);
  const { data } = useGetRealtimeStatusQuery(undefined, {
    pollingInterval: STATUS_POLL_MS,
    skipPollingIfUnfocused: true,
  });

  const totals = closedValues(total);
  const leads = closedValues(leadSeries);
  const lastTotal = totals.at(-1) ?? null;
  const lastLead = leads.at(-1) ?? null;
  const share = lastTotal && lastLead !== null ? lastLead / lastTotal : null;
  const p50 = data?.freshness?.p50_s;
  const p99 = data?.freshness?.p99_s;

  return (
    <div className="mt-8 grid gap-4 sm:grid-cols-2 xl:grid-cols-4">
      <Card
        title="Events per minute"
        icon={<path d="M2.5 11h3l2-5 3 9 2-6 1.5 2h3.5" />}
        value={lastTotal === null ? '–' : formatCount(lastTotal)}
        aside={<Delta value={changeOf(totals)} />}
      >
        <MiniBars values={totals} label="All types, the last 30 complete minutes" />
        <p className="mt-2 flex justify-between gap-2 text-xs text-graphite">
          Against the half hour before
          <a href={exploreTypeHref()} className="font-medium text-pen-deep hover:underline">
            Explore
          </a>
        </p>
      </Card>

      <Card
        title="Busiest type"
        icon={<path d="M4 16V9M8.5 16V4M13 16v-5M17 16v-8" />}
        value={lastLead === null ? '–' : formatCount(lastLead)}
        aside={<Delta value={changeOf(leads)} />}
      >
        <MiniBars values={leads} label={`${lead ? labelOf(lead) : 'The busiest type'}, the last 30 complete minutes`} />
        <p className="mt-2 flex justify-between gap-2 text-xs text-graphite">
          <span className="truncate">
            {lead ? (
              <>
                <span className="text-ink">{labelOf(lead)}</span>
                {share !== null && `, ${Math.round(share * 100)}% of all events`}
              </>
            ) : (
              'Waiting for the first minute'
            )}
          </span>
          {lead && (
            <a
              href={exploreTypeHref(lead)}
              aria-label={`Explore ${labelOf(lead)}`}
              className="shrink-0 font-medium text-pen-deep hover:underline"
            >
              Explore
            </a>
          )}
        </p>
      </Card>

      <Card
        title="Event to chart"
        icon={
          <>
            <circle cx="10" cy="10.5" r="6.5" />
            <path d="M10 7v3.5l2.5 1.5M8 2.5h4" />
          </>
        }
        value={typeof p50 === 'number' ? formatAge(p50) : '–'}
        aside={
          typeof p99 === 'number' && (
            <span
              className={cx(
                'rounded-full px-2 py-0.5 text-xs font-medium',
                p99 <= FRESHNESS_SLO_S ? 'bg-live-soft text-live' : 'bg-stale-soft text-stale-ink',
              )}
            >
              {p99 <= FRESHNESS_SLO_S ? 'Within target' : 'Over target'}
            </span>
          )
        }
      >
        <FreshnessTicks p99={typeof p99 === 'number' ? p99 : null} />
        <p className="mt-2 text-xs text-graphite">
          Typical. Slowest 1% {typeof p99 === 'number' ? formatAge(p99) : '–'}, target {FRESHNESS_SLO_S} s
        </p>
      </Card>

      <Card
        title="Alerts firing"
        icon={
          <>
            <path d="M5 13.5V9a5 5 0 0 1 10 0v4.5l1.5 2h-13z" />
            <path d="M8.5 17.5a1.6 1.6 0 0 0 3 0" />
          </>
        }
        value={firing.length}
        aside={
          <span
            className={cx(
              'rounded-full px-2 py-0.5 text-xs font-medium',
              firing.length ? 'bg-alarm-soft text-alarm' : 'bg-live-soft text-live',
            )}
          >
            {firing.length ? 'Needs a look' : 'All quiet'}
          </span>
        }
      >
        <ul className="space-y-1.5 text-xs">
          {firing.slice(0, 2).map((a) => (
            <li key={a.key} className="flex items-center gap-2 truncate">
              <span aria-hidden="true" className="size-1.5 shrink-0 rounded-full bg-alarm" />
              {a.rule_name}
            </li>
          ))}
          {firing.length === 0 && <li className="text-graphite">No rule is firing right now.</li>}
        </ul>
        <a href="#/alerts" className="mt-2 inline-block text-xs font-medium text-pen-deep hover:underline">
          Open alerts
        </a>
      </Card>
    </div>
  );
}

/** 0 to twice the target as 20 ticks: filled up to the slowest 1%, the target tick in ink. */
function FreshnessTicks({ p99 }: { p99: number | null }) {
  const n = 20;
  const filled = p99 === null ? 0 : Math.min(n, Math.round((p99 / (2 * FRESHNESS_SLO_S)) * n));
  const over = p99 !== null && p99 > FRESHNESS_SLO_S;
  return (
    <div aria-hidden="true" className="flex h-12 items-end gap-[3px]">
      {Array.from({ length: n }, (_, i) => (
        <span
          key={i}
          className={cx(
            'flex-1 rounded-full',
            i === n / 2 - 1 ? 'h-full bg-ink' : 'h-1/2',
            i !== n / 2 - 1 && (i < filled ? (over ? 'bg-stale' : 'bg-live') : 'bg-grid'),
          )}
        />
      ))}
    </div>
  );
}
