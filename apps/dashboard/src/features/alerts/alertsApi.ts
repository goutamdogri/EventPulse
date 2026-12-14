import { api } from '../../services/api';

// The Alerts view's HTTP reads (docs/api-contract.md): the rules, for names, operators and the filter, and the
// transition history, paged by a signed keyset cursor. The live state comes from the realtime `alerts` channel.

export interface Rule {
  rule_id: string;
  name: string;
  description: string | null;
  enabled: boolean;
  severity: string;
  event_type: string;
  metric: string;
  window: string;
  op: string;
  threshold: number;
  clear_value: number | null;
  for_windows: number;
  clear_windows: number;
  version: number;
  updated_at: string;
}

export interface Transition {
  rule_id: string;
  alert_id: string;
  seq: number;
  transition: 'PENDING' | 'PENDING_CANCELLED' | 'FIRING' | 'RESOLVED';
  window_start: string;
  window_end: string;
  value: number | null;
  threshold: number | null;
  reason: string | null;
  created_at: string;
}

export interface HistoryPage {
  from: string;
  to: string;
  rule_id: string | null;
  transitions: Transition[];
  /** null on the last page */
  next_cursor: string | null;
}

export interface HistoryArg {
  from: string;
  to: string;
  rule_id?: string;
}

export const HISTORY_PAGE = 100;
/** pages kept in the cache: at most 200 rows, whatever "Show older" was pressed */
export const HISTORY_MAX_PAGES = 2;

export const alertsApi = api.injectEndpoints({
  endpoints: (builder) => ({
    getRules: builder.query<Rule[], void>({
      query: () => 'v1/rules',
      transformResponse: (r: { rules: Rule[] }) => r.rules,
      providesTags: ['Rules'],
      keepUnusedDataFor: 300,
    }),
    getAlertHistory: builder.infiniteQuery<HistoryPage, HistoryArg, string | null>({
      infiniteQueryOptions: {
        initialPageParam: null,
        getNextPageParam: (last) => last.next_cursor ?? undefined,
        maxPages: HISTORY_MAX_PAGES,
      },
      query: ({ queryArg, pageParam }) => ({
        url: 'v1/alerts/history',
        params: {
          from: queryArg.from,
          to: queryArg.to,
          ...(queryArg.rule_id ? { rule_id: queryArg.rule_id } : {}),
          limit: HISTORY_PAGE,
          ...(pageParam ? { cursor: pageParam } : {}),
        },
      }),
      providesTags: ['AlertHistory'],
    }),
  }),
});

export const { useGetRulesQuery, useGetAlertHistoryInfiniteQuery } = alertsApi;
