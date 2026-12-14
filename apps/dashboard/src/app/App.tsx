import { useEffect, useLayoutEffect, useRef, useState } from 'react';
import { useAppDispatch, useAppSelector } from './hooks';
import { KeyGate } from '../features/auth/KeyGate';
import { selectHasKey, selectKeyLabel, signedOut } from '../features/auth/authSlice';
import { TAB_VIEWS, useHashView, type View } from '../lib/useHashView';
import { FramesDebug } from '../features/realtime/FramesDebug';
import { Overview } from '../features/overview/Overview';
import { AlertsView } from '../features/alerts/AlertsView';
import { AlertBanner } from '../features/alerts/AlertBanner';
import { ALERTS_SPEC } from '../features/alerts/alertsSpec';
import { ExploreView } from '../features/explore/ExploreView';
import { useRealtimeSubscription } from '../features/realtime/useRealtimeSubscription';
import { realtimeStarted, realtimeStopped } from '../features/realtime/realtimeActions';
import { Button, cx } from '../components/ui';
import { LogoMark } from '../components/Trace';
import { ConnectionBadge } from '../components/status/ConnectionBadge';
import { ReconnectBanner } from '../components/status/ReconnectBanner';

const TITLES: Record<View, string> = {
  overview: 'Overview',
  alerts: 'Alerts',
  explore: 'Explore',
  demo: 'Demo',
  debug: 'Connection',
};

// What each view will show; filled by the plan's steps 4-6 (docs/plans/stage-9-dashboard-plan.md).
const COMING: Record<Exclude<View, 'debug' | 'overview' | 'alerts' | 'explore'>, string> = {
  demo: 'Accepted and rate-limited events per tenant, with the demo scenario marked on the timeline.',
};

/** The tab underline: one pen line that slides to the selected view (motion that answers the click). */
function useUnderline(active: View) {
  const refs = useRef(new Map<View, HTMLButtonElement>());
  const [box, setBox] = useState<{ left: number; width: number } | null>(null);
  useLayoutEffect(() => {
    const measure = () => {
      const el = refs.current.get(active);
      setBox(el ? { left: el.offsetLeft, width: el.offsetWidth } : null); // a view with no tab: no underline
    };
    measure();
    window.addEventListener('resize', measure);
    void document.fonts?.ready.then(measure); // the display font changes the tab widths once it loads
    return () => window.removeEventListener('resize', measure);
  }, [active]);
  return { refs, box };
}

/** The view tabs. Their own component, so the underline is measured when the tabs mount (after the key gate). */
function ViewTabs({ view, go }: { view: View; go: (v: View) => void }) {
  const { refs, box } = useUnderline(view);
  return (
    <nav aria-label="Views" className="relative flex h-full items-stretch overflow-x-auto">
      {TAB_VIEWS.map((v) => (
        <button
          key={v}
          ref={(el) => {
            if (el) refs.current.set(v, el);
            else refs.current.delete(v);
          }}
          type="button"
          aria-current={v === view ? 'page' : undefined}
          onClick={() => go(v)}
          className={cx(
            'cursor-pointer rounded-field px-3 text-graphite transition-colors hover:text-ink focus-visible:outline-offset-[-8px]',
            v === view && 'font-medium text-ink',
          )}
        >
          {TITLES[v]}
        </button>
      ))}
      {box && (
        <span
          aria-hidden="true"
          className="absolute bottom-0 h-0.5 rounded-full bg-pen transition-[left,width] duration-300 ease-out"
          style={{ left: box.left, width: box.width }}
        />
      )}
    </nav>
  );
}

export function App() {
  const dispatch = useAppDispatch();
  const hasKey = useAppSelector(selectHasKey);
  const label = useAppSelector(selectKeyLabel);
  const [view, go] = useHashView();

  // one realtime connection for the whole shell; views only declare subscriptions (useRealtimeSubscription)
  useEffect(() => {
    if (!hasKey) return;
    dispatch(realtimeStarted());
    return () => {
      dispatch(realtimeStopped());
    };
  }, [hasKey, dispatch]);
  // the alerts channel for the whole shell: the firing banner shows on every view
  useRealtimeSubscription(hasKey ? ALERTS_SPEC : null);

  if (!hasKey) return <KeyGate />;

  return (
    <div className="flex min-h-screen flex-col">
      <header className="border-b border-grid-strong bg-sheet">
        {/* phones: brand and sign out on one row, the tabs on their own row below; wider: one row */}
        <div className="mx-auto flex max-w-7xl flex-wrap items-center gap-x-6 px-4 sm:h-14 sm:flex-nowrap sm:px-8">
          <span className="flex h-12 items-center gap-2 font-display text-lg font-semibold tracking-tight [font-stretch:90%] sm:h-auto">
            <LogoMark className="h-4 w-7 text-pen" />
            EventPulse
          </span>

          <div className="order-last -mx-1 h-11 w-full sm:order-none sm:mx-0 sm:h-full sm:w-auto">
            <ViewTabs view={view} go={go} />
          </div>

          <span className="flex-1" />

          <span className="hidden sm:flex">
            <ConnectionBadge />
          </span>
          <span className="hidden text-sm whitespace-nowrap text-ink md:inline">{label ?? 'Tenant key'}</span>
          <Button className="whitespace-nowrap" onClick={() => dispatch(signedOut())}>
            Sign out
          </Button>
        </div>
      </header>

      {/* connection and pipeline banner (step 3), firing alerts (step 5) */}
      <div aria-live="polite" className="empty:hidden">
        <ReconnectBanner />
        <AlertBanner onAlertsView={view === 'alerts'} />
      </div>

      <main className="mx-auto w-full max-w-7xl flex-1 px-4 py-8 sm:px-8 sm:py-10">
        <h1 className="font-display text-4xl font-semibold tracking-[-0.025em] [font-stretch:92%]">{TITLES[view]}</h1>
        {view === 'debug' ? (
          <FramesDebug />
        ) : view === 'overview' ? (
          <Overview />
        ) : view === 'alerts' ? (
          <AlertsView />
        ) : view === 'explore' ? (
          <ExploreView />
        ) : (
          <section
            aria-label={`${TITLES[view]} (not built yet)`}
            className="bg-graph mt-6 grid min-h-80 place-items-center rounded-sheet border border-grid-strong p-8"
          >
            <p className="max-w-md rounded-field bg-sheet/90 px-4 py-3 text-center text-graphite">{COMING[view]}</p>
          </section>
        )}
      </main>
    </div>
  );
}
