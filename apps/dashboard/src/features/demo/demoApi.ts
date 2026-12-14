import { api, forTenant } from '../../services/api';

// The Demo view's reads from the query API (docs/api-contract.md), for the signed-in tenant or a watched one (its
// label; the base query puts that tenant's key on the request).

export interface UsageCounts {
  accepted: number;
  rate_limited: number;
  payload_rejected: number;
}
export interface UsageDays {
  from: string;
  to: string;
  days: (UsageCounts & { date: string })[];
  totals: UsageCounts;
}

/** A phase change of a demo scenario: a `demo_marker` event written by tools/demo (`payload.scenario`, `.phase`). */
export interface Marker {
  at: number;
  label: string;
}

interface RawEvent {
  event_id: string;
  occurred_at: string;
  payload: { scenario?: unknown; phase?: unknown } | null;
}

/** GET /v1/usage is polled this often while the Demo view is open */
export const USAGE_POLL_MS = 30_000;
/** new phase markers show within this long */
export const MARKER_POLL_MS = 15_000;

export const demoApi = api.injectEndpoints({
  endpoints: (builder) => ({
    getUsage: builder.query<UsageDays, { tenant?: string }>({
      query: ({ tenant }) => forTenant(tenant, { url: 'v1/usage' }),
      providesTags: ['Usage'],
    }),
    /** the demo_marker events in [from, to) (at most 24 h), oldest first */
    getMarkers: builder.query<Marker[], { tenant?: string; from: string; to: string }>({
      query: ({ tenant, from, to }) =>
        forTenant(tenant, { url: 'v1/events', params: { type: 'demo_marker', from, to, limit: 200 } }),
      transformResponse: (r: { events: RawEvent[] }) =>
        r.events
          .map((e) => {
            const phase = typeof e.payload?.phase === 'string' ? e.payload.phase : 'marker';
            const scenario = typeof e.payload?.scenario === 'string' ? e.payload.scenario : null;
            return { at: Date.parse(e.occurred_at), label: scenario ? `${scenario}: ${phase}` : phase };
          })
          .filter((m) => Number.isFinite(m.at))
          .sort((a, b) => a.at - b.at),
    }),
  }),
});

export const { useGetUsageQuery, useGetMarkersQuery } = demoApi;
