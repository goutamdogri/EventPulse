import { useEffect, useRef, useState } from 'react';
import { useAppSelector } from '../../app/hooks';
import { formatClock } from '../../components/status/format';
import { selectFiringAlerts } from './alertsSlice';

// Firing alerts from every view (S9-F7), as a bell beside the page title: a red count, and a short list of what is
// firing with the way to the Alerts view. The sentence a banner used to show is kept for screen readers; the shell
// renders this inside an aria-live slot, so a new firing alert is still announced once.

export function AlertBanner({ onAlertsView }: { onAlertsView: boolean }) {
  const firing = useAppSelector(selectFiringAlerts);
  const offsetMs = useAppSelector((s) => s.status.offsetMs);
  const [open, setOpen] = useState(false);
  const box = useRef<HTMLDivElement>(null);

  // the list closes on a click outside it and on Escape
  useEffect(() => {
    if (!open) return;
    const onDown = (e: PointerEvent) => {
      if (!box.current?.contains(e.target as Node)) setOpen(false);
    };
    const onKey = (e: KeyboardEvent) => e.key === 'Escape' && setOpen(false);
    document.addEventListener('pointerdown', onDown);
    document.addEventListener('keydown', onKey);
    return () => {
      document.removeEventListener('pointerdown', onDown);
      document.removeEventListener('keydown', onKey);
    };
  }, [open]);

  const first = firing[0];
  if (!first) return null;
  const more = firing.length - 1;
  const count = `${firing.length} ${firing.length === 1 ? 'alert' : 'alerts'} firing`;

  return (
    <div ref={box} data-testid="alert-banner" className="relative">
      <p className="sr-only">
        {first.rule_name} is firing since {formatClock(first.occurred_at, offsetMs)}.
        {more > 0 && ` ${more} more ${more === 1 ? 'alert is' : 'alerts are'} firing.`}
      </p>
      <button
        type="button"
        aria-expanded={open}
        aria-label={count}
        onClick={() => setOpen((o) => !o)}
        className="relative grid size-9 cursor-pointer place-items-center rounded-full border border-grid-strong bg-sheet text-ink transition-colors hover:bg-paper"
      >
        <svg
          aria-hidden="true"
          viewBox="0 0 20 20"
          className="size-[18px]"
          fill="none"
          stroke="currentColor"
          strokeWidth="1.5"
          strokeLinecap="round"
          strokeLinejoin="round"
        >
          <path d="M5 13.5V9a5 5 0 0 1 10 0v4.5l1.5 2h-13z" />
          <path d="M8.5 17.5a1.6 1.6 0 0 0 3 0" />
        </svg>
        <span
          aria-hidden="true"
          className="absolute -top-1 -right-1 grid h-[18px] min-w-[18px] place-items-center rounded-full bg-alarm px-1 text-[11px] font-medium text-sheet ring-2 ring-paper"
        >
          {firing.length}
        </span>
      </button>

      {open && (
        <div className="absolute top-12 right-0 z-30 w-80 rounded-[18px] border border-grid-strong bg-sheet p-2 shadow-pop">
          <p className="px-3 pt-2 pb-1 text-xs text-graphite">{count}</p>
          <ul>
            {firing.map((a) => (
              <li key={a.key} className="flex items-start gap-3 rounded-field px-3 py-2.5">
                <span aria-hidden="true" className="mt-1.5 size-2 shrink-0 rounded-full bg-alarm" />
                <span className="min-w-0">
                  <span className="block truncate font-medium">{a.rule_name}</span>
                  <span className="text-xs text-graphite">Firing since {formatClock(a.occurred_at, offsetMs)}</span>
                </span>
              </li>
            ))}
          </ul>
          {!onAlertsView && (
            <a
              href="#/alerts"
              onClick={() => setOpen(false)}
              className="mt-1 block rounded-full bg-ink px-4 py-2 text-center text-sm font-medium text-sheet hover:bg-ink/85"
            >
              Open alerts
            </a>
          )}
        </div>
      )}
    </div>
  );
}
