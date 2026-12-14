import { PATH_TICKET } from '@eventpulse/realtime-protocol';
import { api, forTenant, type ApiError } from '../../services/api';
import type { ThunkDispatch, UnknownAction } from '@reduxjs/toolkit';
import type { TicketResult } from '../../realtime/connection';

/** POST /v1/realtime/ticket (docs/realtime-protocol.md §3.1): a single-use ticket for one connection attempt. */
export interface TicketResponse {
  ticket: string;
  expires_at: string;
  ws_url: string;
  sse_url: string;
  heartbeat_ms: number;
}

export const realtimeApi = api.injectEndpoints({
  endpoints: (builder) => ({
    // a mutation: every attempt needs a new ticket, so nothing is cached or shared between callers
    // `tenant`: a watched tenant's label (its key is read by the base query, never passed here); none: the signed-in one
    issueTicket: builder.mutation<TicketResponse, { tenant?: string } | void>({
      query: (a) => forTenant(a?.tenant, { url: PATH_TICKET.slice(1), method: 'POST' }),
    }),
  }),
});

/** What the connection core gets: a ticket, or what to do without one. Never carries the key or the ticket's claims. */
export function ticketResult(r: { data: TicketResponse } | { error: ApiError }): TicketResult {
  if ('data' in r) return { ok: true, ticket: r.data.ticket };
  const e = r.error;
  if (e.status === 401 || e.status === 403) return { ok: false, reason: 'bad_key' };
  return { ok: false, reason: 'retry', ...(e.retryAfterS !== null ? { retryAfterMs: e.retryAfterS * 1000 } : {}) };
}

/** Any store's dispatch with thunks (structural: the store's own AppDispatch type is built from this middleware). */
export type ThunkCapableDispatch = ThunkDispatch<unknown, unknown, UnknownAction>;

/**
 * The connection core's `getTicket`, from the store's dispatch. `track: false`: the mutation leaves no entry in the
 * api slice, so a ticket never sits in Redux state (or in DevTools).
 */
export function ticketFetcher(dispatch: ThunkCapableDispatch, tenant?: string): () => Promise<TicketResult> {
  return async () => {
    const res = await dispatch(
      realtimeApi.endpoints.issueTicket.initiate(tenant ? { tenant } : undefined, { track: false }),
    );
    return ticketResult(res.error ? { error: res.error as ApiError } : { data: res.data as TicketResponse });
  };
}
