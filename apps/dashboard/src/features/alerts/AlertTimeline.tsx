import { exploreHref } from '../explore/exploreUrl';
import type { Rule, Transition } from './alertsApi';
import { formatSince } from './AlertCard';

// The history as a timeline: one lane per rule across the range, a bar for each time it fired (amber while pending,
// red while firing). Patterns ("every evening", "after each deploy") show at a glance; the table below lists the
// changes one by one. Built from every transition of the range (up to the timeline's cap).

export interface Episode {
  ruleId: string;
  alertId: string;
  /** pending started (null: went straight to firing, or the start is older than the loaded history) */
  pendingAt: number | null;
  /** firing started (null: cancelled while pending) */
  firingAt: number | null;
  /** resolved or cancelled (null: still open) */
  endAt: number | null;
}

/** Transitions (any order) grouped into one episode per alert, oldest first. */
export function episodesOf(transitions: readonly Transition[]): Episode[] {
  const by = new Map<string, Episode>();
  const sorted = [...transitions].sort(
    (a, b) => Date.parse(a.window_start) - Date.parse(b.window_start) || a.seq - b.seq,
  );
  for (const t of sorted) {
    const key = `${t.rule_id}|${t.alert_id}`;
    const e = by.get(key) ?? { ruleId: t.rule_id, alertId: t.alert_id, pendingAt: null, firingAt: null, endAt: null };
    const at = Date.parse(t.window_start);
    if (t.transition === 'PENDING') e.pendingAt ??= at;
    else if (t.transition === 'FIRING') e.firingAt ??= at;
    else e.endAt = at; // RESOLVED or PENDING_CANCELLED
    by.set(key, e);
  }
  return [...by.values()].sort((a, b) => start(a) - start(b));
}

const start = (e: Episode) => e.pendingAt ?? e.firingAt ?? e.endAt ?? 0;

const dayFmt = new Intl.DateTimeFormat(undefined, { weekday: 'short', day: 'numeric' });
const whenFmt = new Intl.DateTimeFormat(undefined, {
  month: 'short',
  day: 'numeric',
  hour: '2-digit',
  minute: '2-digit',
  hour12: false,
});

export function AlertTimeline({
  transitions,
  rules,
  from,
  to,
  partial,
  loading = false,
}: {
  transitions: readonly Transition[];
  rules: Map<string, Rule>;
  from: number;
  to: number;
  /** the range had more changes than the timeline reads: the oldest bars are missing */
  partial: boolean;
  /** the changes are still loading */
  loading?: boolean;
}) {
  const episodes = episodesOf(transitions);
  const laneIds = [...new Set([...rules.keys(), ...episodes.map((e) => e.ruleId)])];
  const pct = (t: number) => `${(Math.min(Math.max(t, from), to) - from) / ((to - from) / 100)}%`;
  const width = (a: number, b: number) => `max(4px, ${((Math.min(b, to) - Math.max(a, from)) / (to - from)) * 100}%)`;
  // a tick at each local midnight in the range
  const days: number[] = [];
  const d = new Date(from);
  d.setHours(24, 0, 0, 0);
  for (; d.getTime() < to; d.setDate(d.getDate() + 1)) days.push(d.getTime());

  return (
    <figure className="mt-4">
      <div className="grid grid-cols-[minmax(7rem,11rem)_minmax(0,1fr)] gap-x-4">
        {/* the day axis */}
        <span />
        <div className="relative h-5 text-[11px] text-graphite">
          {days.map((t) => (
            <span key={t} className="absolute -translate-x-1/2 whitespace-nowrap" style={{ left: pct(t) }}>
              {dayFmt.format(t)}
            </span>
          ))}
        </div>

        {laneIds.map((id) => {
          const name = rules.get(id)?.name ?? id;
          const mine = episodes.filter((e) => e.ruleId === id);
          return (
            <div key={id} className="contents">
              <span className="truncate border-t border-grid py-2.5 text-sm" title={name}>
                {name}
              </span>
              <div className="relative border-t border-grid">
                {days.map((t) => (
                  <span
                    key={t}
                    aria-hidden="true"
                    className="absolute inset-y-0 w-px bg-grid"
                    style={{ left: pct(t) }}
                  />
                ))}
                {mine.map((e) => {
                  const end = e.endAt ?? to;
                  const fireEnd = e.firingAt === null ? null : end;
                  const label =
                    e.firingAt !== null
                      ? `${name} fired ${whenFmt.format(e.firingAt)}, for ${formatSince(end - e.firingAt)}${e.endAt === null ? ', still firing' : ''}`
                      : `${name} pending ${whenFmt.format(e.pendingAt ?? end)}, cancelled`;
                  return (
                    <a
                      key={e.alertId}
                      href={exploreHref({
                        at: e.firingAt ?? e.pendingAt ?? end,
                        type: rules.get(id)?.event_type,
                        metric: rules.get(id)?.metric,
                      })}
                      aria-label={label}
                      title={label}
                      className="group absolute top-1/2 flex h-3.5 -translate-y-1/2 overflow-hidden rounded-full ring-2 ring-sheet transition-transform hover:scale-y-125"
                      style={{
                        left: pct(e.pendingAt ?? e.firingAt ?? end),
                        width: width(e.pendingAt ?? e.firingAt ?? end, end),
                      }}
                    >
                      {e.pendingAt !== null && (
                        <span
                          className="h-full bg-stale"
                          style={{ flexGrow: (e.firingAt ?? end) - e.pendingAt || 1 }}
                        />
                      )}
                      {e.firingAt !== null && fireEnd !== null && (
                        <span className="h-full bg-alarm" style={{ flexGrow: fireEnd - e.firingAt || 1 }} />
                      )}
                    </a>
                  );
                })}
              </div>
            </div>
          );
        })}
      </div>
      <figcaption className="mt-3 flex flex-wrap items-center gap-x-4 gap-y-1 text-xs text-graphite">
        <span className="inline-flex items-center gap-1.5">
          <span aria-hidden="true" className="h-2 w-4 rounded-full bg-alarm" />
          Firing
        </span>
        <span className="inline-flex items-center gap-1.5">
          <span aria-hidden="true" className="h-2 w-4 rounded-full bg-stale" />
          Pending
        </span>
        <span>Select a bar to see it in Explore.</span>
        {loading && <span>Loading the last 7 days.</span>}
        {partial && <span>Too many changes to draw them all: the oldest are left out.</span>}
      </figcaption>
    </figure>
  );
}
