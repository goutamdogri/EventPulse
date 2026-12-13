import { useEffect } from 'react';
import { useAppDispatch } from '../../app/hooks';
import type { SubscribeSpec } from '../../realtime/transport';
import { subscribed, unsubscribed } from './realtimeActions';

/**
 * A view declares what it needs; it never opens a connection. Subscribes on mount and unsubscribes on unmount (the
 * middleware ref-counts by id, so two components with the same spec share one subscription). The spec is compared by
 * value, so an inline object literal does not resubscribe on every render.
 */
export function useRealtimeSubscription(spec: SubscribeSpec | null): void {
  const dispatch = useAppDispatch();
  const key = spec ? JSON.stringify(spec) : null;
  useEffect(() => {
    if (!key) return;
    const s = JSON.parse(key) as SubscribeSpec;
    dispatch(subscribed(s));
    return () => {
      dispatch(unsubscribed({ id: s.id }));
    };
  }, [key, dispatch]);
}
