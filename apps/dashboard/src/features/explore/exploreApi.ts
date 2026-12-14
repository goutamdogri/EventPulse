import { api } from '../../services/api';
import type { WindowName } from './range';

// Explore's reads from the query API (docs/api-contract.md), stored aggregates over any past range.

export interface AggregateRow {
  type: string;
  window_start: string;
  window_end: string;
  cnt: number;
  value_cnt: number;
  sum: number | null;
  min: number | null;
  max: number | null;
  avg: number | null;
  is_final: boolean | null;
}

export interface AggregatesResponse {
  window: WindowName;
  from: string;
  to: string;
  rows: AggregateRow[];
  meta: { watermark_ms: number | null };
}

export interface AggregatesArg {
  window: WindowName;
  from: string;
  to: string;
  /** sorted, so the same set is the same cache entry */
  types: string[];
}

export interface TypeCount {
  type: string;
  cnt: number;
}

export const exploreApi = api.injectEndpoints({
  endpoints: (builder) => ({
    /** The type picker: every type with data in the range, busiest first. */
    getTypes: builder.query<TypeCount[], { window: WindowName; from: string; to: string }>({
      query: (a) => ({ url: 'v1/types', params: { window: a.window, from: a.from, to: a.to } }),
      transformResponse: (r: { types: TypeCount[] }) => r.types,
      providesTags: ['Types'],
      keepUnusedDataFor: 300,
    }),
    getTopTypes: builder.query<TypeCount[], { from: string; to: string; limit: number }>({
      query: (a) => ({ url: 'v1/aggregates/top-types', params: a }),
      transformResponse: (r: { types: TypeCount[] }) => r.types,
    }),
    getAggregates: builder.query<AggregatesResponse, AggregatesArg>({
      query: (a) => ({
        url: 'v1/aggregates',
        params: { window: a.window, from: a.from, to: a.to, ...(a.types.length ? { type: a.types.join(',') } : {}) },
      }),
    }),
  }),
});

export const { useGetTypesQuery, useGetTopTypesQuery, useGetAggregatesQuery } = exploreApi;
