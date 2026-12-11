// Ticket issuance through query-api (POST /v1/realtime/ticket, step 1). Returns the HTTP status too, so the
// security tests can assert refusals.

import { PATH_TICKET } from '@eventpulse/realtime-protocol';
import { QUERY_API_URL } from './env.js';

export interface TicketResponse {
  status: number;
  ticket?: string;
  expires_at?: string;
  ws_url?: string;
  sse_url?: string;
  heartbeat_ms?: number;
  body: any;
  retryAfter: string | null;
}

export async function issueTicket(apiKey: string, baseUrl = QUERY_API_URL): Promise<TicketResponse> {
  const r = await fetch(`${baseUrl}${PATH_TICKET}`, { method: 'POST', headers: { authorization: `Bearer ${apiKey}`, 'content-type': 'application/json' }, body: '{}' });
  const body = await r.json().catch(() => null);
  return { status: r.status, ...(r.ok ? body : {}), body, retryAfter: r.headers.get('retry-after') };
}
