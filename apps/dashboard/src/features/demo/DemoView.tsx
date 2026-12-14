import { useAppDispatch, useAppSelector } from '../../app/hooks';
import { tenantKeys } from '../../services/tenantKeys';
import { selectKeyLabel } from '../auth/authSlice';
import { tenantUnwatched } from '../realtime/realtimeActions';
import { useRealtimeSubscription } from '../realtime/useRealtimeSubscription';
import { USAGE_SPEC } from './specs';
import { TenantUsagePanel } from './TenantUsagePanel';
import { selectWatched } from './usageSlice';
import { WatchTenantForm } from './WatchTenantForm';

// The Demo view (S9-F10, browser half): each tenant's ingest per second, accepted and refused, side by side, with the
// demo scenario's phases marked; and the way into video mode for recording.

export function useUnwatch() {
  const dispatch = useAppDispatch();
  return (label: string) => {
    dispatch(tenantUnwatched({ label }));
    tenantKeys.remove(label);
  };
}

export function DemoView() {
  useRealtimeSubscription(USAGE_SPEC);
  const label = useAppSelector(selectKeyLabel);
  const watched = useAppSelector(selectWatched);
  const unwatch = useUnwatch();

  return (
    <div className="mt-6 flex flex-col gap-6">
      <div className="flex flex-wrap items-baseline justify-between gap-x-6 gap-y-2">
        <p className="max-w-prose text-graphite">
          What each tenant sends per second, and what ingest refused. Violet lines mark the phases of a demo scenario.
        </p>
        <a
          href="#/video"
          className="rounded-field border border-grid-strong bg-sheet px-4 py-2 text-sm font-medium text-ink hover:border-graphite"
        >
          Open video mode
        </a>
      </div>
      <div className="grid gap-6 xl:grid-cols-2">
        <TenantUsagePanel title={label ?? 'Your tenant'} />
        {watched.map((w) => (
          <TenantUsagePanel
            key={w.label}
            tenant={w.label}
            title={w.label}
            watched={w}
            onRemove={() => unwatch(w.label)}
          />
        ))}
      </div>
      <WatchTenantForm />
    </div>
  );
}
