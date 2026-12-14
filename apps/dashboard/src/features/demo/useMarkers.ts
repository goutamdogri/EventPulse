import { useEffect, useState } from 'react';
import { skipToken } from '@reduxjs/toolkit/query/react';
import { useAppSelector } from '../../app/hooks';
import { selectHasKey } from '../auth/authSlice';
import { MARKER_POLL_MS, useGetMarkersQuery, type Marker } from './demoApi';

const NONE: readonly Marker[] = [];

/**
 * The demo_marker events of the last `spanMs` (at most 24 h) for a tenant, polled while mounted. The range moves on
 * each minute, so the query argument (and the cache entry) changes once a minute, not on every clock tick.
 */
export function useMarkers(spanMs: number, tenant?: string, enabled = true): readonly Marker[] {
  const [minute, setMinute] = useState(() => Math.floor(Date.now() / 60_000) * 60_000);
  useEffect(() => {
    const id = setTimeout(() => setMinute(Math.floor(Date.now() / 60_000) * 60_000), minute + 60_000 - Date.now());
    return () => clearTimeout(id);
  }, [minute]);
  // no key, no request (a 401 signs out, and the views go with it)
  const hasKey = useAppSelector(selectHasKey);
  const to = minute + 60_000;
  const from = Math.floor((to - spanMs) / 60_000) * 60_000 - 60_000;
  const { data } = useGetMarkersQuery(
    enabled && hasKey
      ? { ...(tenant ? { tenant } : {}), from: new Date(from).toISOString(), to: new Date(to).toISOString() }
      : skipToken,
    { pollingInterval: MARKER_POLL_MS, skipPollingIfUnfocused: true },
  );
  return data ?? NONE;
}
