import {
  createApi,
  fetchBaseQuery,
  type BaseQueryFn,
  type FetchArgs,
  type FetchBaseQueryError,
} from '@reduxjs/toolkit/query/react';
import { credentials } from './credentials';
import { keyRejected } from '../features/auth/authSlice';

// The one RTK Query API slice. Every HTTP call of the dashboard goes through it; features add their endpoints with
// api.injectEndpoints (overview, alerts, explore, demo, realtime ticket). Same origin only: the edge (:8080) or the
// Vite dev proxy that mirrors it, so no CORS and the SSE resume cookie works.

/** One error shape for every endpoint (docs/api-contract.md: `{ statusCode, error, message }`). */
export interface ApiError {
  /** HTTP status, or what went wrong before one arrived. */
  status: number | 'network' | 'parse' | 'timeout';
  /** The API's machine-readable `error` code (`rate_limited`, `bad_request`, ...), when there is one. */
  code: string | null;
  message: string;
  /** From `Retry-After` on 429 / 503. */
  retryAfterS: number | null;
  /** The body's `reason` (`too_many_points`, `clickhouse_unavailable`, ...), when there is one. */
  reason: string | null;
  /** The rest of the error body (e.g. `suggested_window` with `too_many_points`); null without a JSON body. */
  body: Readonly<Record<string, unknown>> | null;
}

export const TAG_TYPES = ['Types', 'Rules', 'Alerts', 'AlertHistory', 'Usage'] as const;

const origin = typeof window === 'undefined' ? 'http://localhost' : window.location.origin;

const rawBaseQuery = fetchBaseQuery({
  baseUrl: `${origin}/`,
  prepareHeaders: (headers) => {
    const key = credentials.get();
    if (key) headers.set('authorization', `Bearer ${key}`);
    return headers;
  },
});

function retryAfter(res: Response | undefined): number | null {
  const v = res?.headers.get('retry-after');
  if (!v) return null;
  const s = Number(v);
  return Number.isFinite(s) && s >= 0 ? s : null;
}

export function toApiError(e: FetchBaseQueryError, res?: Response): ApiError {
  if (typeof e.status === 'number') {
    const data = e.data !== null && typeof e.data === 'object' ? (e.data as Record<string, unknown>) : null;
    const body = data ?? {};
    return {
      status: e.status,
      code: typeof body.error === 'string' ? body.error : null,
      message: typeof body.message === 'string' ? body.message : `HTTP ${e.status}`,
      retryAfterS: retryAfter(res),
      reason: typeof body.reason === 'string' ? body.reason : null,
      body: data,
    };
  }
  switch (e.status) {
    case 'FETCH_ERROR':
      return { status: 'network', code: null, message: 'network error', retryAfterS: null, reason: null, body: null };
    case 'PARSING_ERROR':
      return {
        status: 'parse',
        code: null,
        message: 'unreadable response',
        retryAfterS: null,
        reason: null,
        body: null,
      };
    case 'TIMEOUT_ERROR':
      return {
        status: 'timeout',
        code: null,
        message: 'request timed out',
        retryAfterS: null,
        reason: null,
        body: null,
      };
    default:
      return { status: 'network', code: null, message: e.error, retryAfterS: null, reason: null, body: null };
  }
}

/** The raw base query with errors mapped to ApiError; a 401 means the key is wrong or revoked. */
export const baseQuery: BaseQueryFn<string | FetchArgs, unknown, ApiError> = async (args, api, extra) => {
  const result = await rawBaseQuery(args, api, extra);
  if (!result.error) return { data: result.data, meta: result.meta };
  const error = toApiError(result.error, result.meta?.response);
  if (error.status === 401) api.dispatch(keyRejected('bad_key'));
  return { error, meta: result.meta };
};

export const api = createApi({
  reducerPath: 'api',
  baseQuery,
  tagTypes: TAG_TYPES,
  endpoints: () => ({}),
});
