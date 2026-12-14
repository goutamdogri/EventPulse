import { useAppSelector } from '../../app/hooks';
import { formatClock } from '../../components/status/format';
import { selectFiringAlerts } from './alertsSlice';

// A firing alert shows from every view (S9-F7): the rule, since when, and the way to the Alerts view. Rendered inside
// the shell's aria-live slot, so a new firing alert is announced once.

export function AlertBanner({ onAlertsView }: { onAlertsView: boolean }) {
  const firing = useAppSelector(selectFiringAlerts);
  const offsetMs = useAppSelector((s) => s.status.offsetMs);
  const first = firing[0];
  if (!first) return null;
  const more = firing.length - 1;
  return (
    <div data-testid="alert-banner" className="border-b border-alarm/30 bg-alarm-soft">
      <p className="mx-auto flex max-w-7xl flex-wrap items-baseline gap-x-3 gap-y-0.5 px-4 py-2.5 text-sm sm:px-8">
        <span aria-hidden="true" className="size-2 shrink-0 self-center rounded-full bg-alarm" />
        <span className="font-medium text-ink">
          {first.rule_name} is firing since {formatClock(first.occurred_at, offsetMs)}.
        </span>
        {more > 0 && (
          <span className="text-ink">
            {more} more {more === 1 ? 'alert is' : 'alerts are'} firing.
          </span>
        )}
        {!onAlertsView && (
          <a href="#/alerts" className="font-medium text-ink underline decoration-alarm/60 underline-offset-3">
            Open alerts
          </a>
        )}
      </p>
    </div>
  );
}
