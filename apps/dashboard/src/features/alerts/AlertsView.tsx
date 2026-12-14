import { useMemo, useState } from 'react';
import type { WireAlert } from '@eventpulse/realtime-protocol';
import { useAppSelector } from '../../app/hooks';
import { formatClock } from '../../components/status/format';
import { Button, Select, cx } from '../../components/ui';
import { exploreHref } from '../explore/exploreUrl';
import {
  HISTORY_MAX_PAGES,
  HISTORY_PAGE,
  useGetAlertHistoryInfiniteQuery,
  useGetRulesQuery,
  type Rule,
  type Transition,
} from './alertsApi';
import { selectLiveAlerts } from './alertsSlice';

// The Alerts view (S9-F7): what is firing or pending now (the live channel), and every change of the last 7 days
// (the history, paged). Each row links to Explore at the alert's window.

const STATE: Record<WireAlert['state'] | Transition['transition'], { text: string; dot: string }> = {
  FIRING: { text: 'Firing', dot: 'bg-alarm' },
  PENDING: { text: 'Pending', dot: 'bg-stale' },
  RESOLVED: { text: 'Resolved', dot: 'bg-live' },
  OK: { text: 'OK', dot: 'bg-offline' },
  PENDING_CANCELLED: { text: 'Cancelled', dot: 'bg-offline' },
};

const HISTORY_DAYS = 7;
const dateTime = new Intl.DateTimeFormat(undefined, {
  month: 'short',
  day: 'numeric',
  hour: '2-digit',
  minute: '2-digit',
  hour12: false,
});
const num = new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 });

function StateMark({ state }: { state: keyof typeof STATE }) {
  const s = STATE[state];
  return (
    <span className="inline-flex items-center gap-2 whitespace-nowrap">
      <span aria-hidden="true" className={cx('size-2 rounded-full', s.dot)} />
      {s.text}
    </span>
  );
}

/** "3.4 > 2": the value against the rule's threshold, with the rule's operator when it is known. */
function versus(value: number | null, threshold: number | null, rule: Rule | undefined) {
  if (value === null && threshold === null) return '–';
  const v = value === null ? '–' : num.format(value);
  if (threshold === null) return v;
  return rule ? `${v} ${rule.op} ${num.format(threshold)}` : `${v} (threshold ${num.format(threshold)})`;
}

const Th = ({ children, className }: { children: React.ReactNode; className?: string }) => (
  <th scope="col" className={cx('py-2 pr-4 text-left font-normal text-graphite', className)}>
    {children}
  </th>
);

function LiveAlerts({ rules }: { rules: Map<string, Rule> }) {
  const alerts = useAppSelector(selectLiveAlerts);
  const offsetMs = useAppSelector((s) => s.status.offsetMs);
  const recentMs = useAppSelector((s) => s.alerts.recentMs);
  const firing = alerts.filter((a) => a.state === 'FIRING').length;
  const pending = alerts.filter((a) => a.state === 'PENDING').length;
  return (
    <section aria-labelledby="now-title" className="rounded-sheet border border-grid-strong bg-sheet p-5">
      <div className="flex flex-wrap items-baseline justify-between gap-x-6 gap-y-1">
        <h2 id="now-title" className="font-display text-xl font-semibold tracking-[-0.01em]">
          Now
        </h2>
        <p className="text-sm text-graphite">
          {firing} firing, {pending} pending
        </p>
      </div>
      {alerts.length === 0 ? (
        <p className="mt-3 text-sm text-graphite">
          Nothing is firing or pending. Alerts resolved in the last {Math.round((recentMs ?? 3_600_000) / 60_000)}{' '}
          minutes show here too.
        </p>
      ) : (
        <div className="relative -mx-5 mt-3 overflow-x-auto px-5">
          <table className="w-full min-w-[34rem] text-sm">
            <thead>
              <tr>
                <Th>Rule</Th>
                <Th>State</Th>
                <Th>Since</Th>
                <Th className="text-right">Value</Th>
                <Th className="sr-only">Explore</Th>
              </tr>
            </thead>
            <tbody>
              {alerts.map((a) => {
                const rule = rules.get(a.rule_id);
                return (
                  <tr key={a.key} data-state={a.state} className="border-t border-grid">
                    <th scope="row" className="py-2.5 pr-4 text-left font-normal">
                      <span className="font-medium">{a.rule_name}</span>
                      <span className="ml-2 text-graphite">{a.severity}</span>
                    </th>
                    <td className="py-2.5 pr-4">
                      <StateMark state={a.state} />
                    </td>
                    <td className="py-2.5 pr-4 tabular-nums">{formatClock(a.occurred_at, offsetMs)}</td>
                    <td className="py-2.5 pr-4 text-right tabular-nums">{versus(a.value, a.threshold, rule)}</td>
                    <td className="py-2.5 text-right">
                      <a
                        className="text-pen underline-offset-3 hover:underline"
                        aria-label={`Explore ${a.rule_name}`}
                        href={exploreHref({ at: a.window_start, type: rule?.event_type, metric: rule?.metric })}
                      >
                        Explore
                      </a>
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}

/** The history's range: the last 7 days up to the minute it was opened; "Back to newest" moves it to now. */
function historyRange(now: number) {
  const to = Math.ceil(now / 60_000) * 60_000;
  return { from: new Date(to - HISTORY_DAYS * 86_400_000).toISOString(), to: new Date(to).toISOString() };
}

function History({ rules }: { rules: Map<string, Rule> }) {
  const [anchor, setAnchor] = useState(() => Date.now());
  const [ruleId, setRuleId] = useState('');
  const arg = useMemo(() => ({ ...historyRange(anchor), ...(ruleId ? { rule_id: ruleId } : {}) }), [anchor, ruleId]);
  const { data, error, isFetching, isLoading, hasNextPage, fetchNextPage, isFetchingNextPage, refetch } =
    useGetAlertHistoryInfiniteQuery(arg);
  const rows = data?.pages.flatMap((p) => p.transitions) ?? [];
  // at most 2 pages are kept: once a third is loaded, the newest page leaves (its param was the first, null)
  const dropped = !!data?.pageParams[0];

  return (
    <section aria-labelledby="history-title" className="rounded-sheet border border-grid-strong bg-sheet p-5">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <h2 id="history-title" className="font-display text-xl font-semibold tracking-[-0.01em]">
            History
          </h2>
          <p className="mt-0.5 text-sm text-graphite">Every change of the last {HISTORY_DAYS} days, newest first.</p>
        </div>
        <label className="flex items-center gap-2 text-sm text-graphite">
          Rule
          <Select value={ruleId} onChange={(e) => setRuleId(e.target.value)}>
            <option value="">All rules</option>
            {[...rules.values()].map((r) => (
              <option key={r.rule_id} value={r.rule_id}>
                {r.name}
              </option>
            ))}
          </Select>
        </label>
      </div>

      {error ? (
        <div role="alert" className="mt-4 flex flex-wrap items-center gap-3 text-sm">
          <span>The history could not be loaded ({'status' in error ? String(error.status) : 'error'}).</span>
          <Button onClick={() => void refetch()}>Try again</Button>
        </div>
      ) : isLoading ? (
        <p className="mt-4 text-sm text-graphite">Loading the history.</p>
      ) : rows.length === 0 ? (
        <p className="mt-4 text-sm text-graphite">No changes in the last {HISTORY_DAYS} days.</p>
      ) : (
        <>
          {dropped && (
            <p className="mt-4 flex flex-wrap items-center gap-3 text-sm text-graphite">
              Showing older changes: the newest are no longer in this list.
              <Button onClick={() => setAnchor(Date.now())}>Back to newest</Button>
            </p>
          )}
          <div className="relative -mx-5 mt-3 overflow-x-auto px-5">
            <table
              aria-label="Alert history"
              className={cx(
                'w-full min-w-[34rem] text-sm transition-opacity',
                isFetching && !isFetchingNextPage && 'opacity-60',
              )}
            >
              <thead>
                <tr>
                  <Th>When</Th>
                  <Th>Rule</Th>
                  <Th>Change</Th>
                  <Th className="text-right">Value</Th>
                  <Th className="sr-only">Explore</Th>
                </tr>
              </thead>
              <tbody>
                {rows.map((t) => {
                  const rule = rules.get(t.rule_id);
                  const at = Date.parse(t.window_start);
                  return (
                    <tr key={`${t.alert_id}|${t.seq}`} className="border-t border-grid">
                      <td className="py-2 pr-4 whitespace-nowrap tabular-nums">{dateTime.format(at)}</td>
                      <th scope="row" className="py-2 pr-4 text-left font-normal">
                        {rule?.name ?? t.rule_id}
                      </th>
                      <td className="py-2 pr-4">
                        <StateMark state={t.transition} />
                      </td>
                      <td className="py-2 pr-4 text-right tabular-nums">{versus(t.value, t.threshold, rule)}</td>
                      <td className="py-2 text-right">
                        <a
                          className="text-pen underline-offset-3 hover:underline"
                          aria-label={`Explore ${rule?.name ?? t.rule_id}`}
                          href={exploreHref({ at, type: rule?.event_type, metric: rule?.metric })}
                        >
                          Explore
                        </a>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
          <div className="mt-4 flex items-center gap-3">
            {hasNextPage && (
              <Button variant="primary" disabled={isFetchingNextPage} onClick={() => void fetchNextPage()}>
                {isFetchingNextPage ? 'Loading' : 'Show older'}
              </Button>
            )}
            <span className="text-sm text-graphite">
              {rows.length} changes in this list (at most {HISTORY_PAGE * HISTORY_MAX_PAGES})
            </span>
          </div>
        </>
      )}
    </section>
  );
}

export function AlertsView() {
  const { data: rules } = useGetRulesQuery();
  const byId = useMemo(() => new Map((rules ?? []).map((r) => [r.rule_id, r])), [rules]);
  return (
    <div className="mt-6 flex flex-col gap-6">
      <LiveAlerts rules={byId} />
      <History rules={byId} />
    </div>
  );
}
