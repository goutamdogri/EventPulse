// POST /v1/realtime/ticket (Stage 9, S9-F5; docs/realtime-protocol.md "Authentication"). Framework-free so it is
// unit-tested without Nest; realtime.controller.ts is the thin HTTP layer.
//
//   the tenant      from the API key only (ApiKeyGuard ran before); the reserved __probe tenant gets no ticket (403)
//   kh              first 16 hex of sha256(the presented key): the gateway closes the connections of a revoked key
//   rate            TICKET_RATE_PER_S / TICKET_BURST per tenant (token bucket, key rl:tb:{ticket:<tenant>}), so a
//                   client stuck in a reconnect loop cannot turn into a ticket flood; 429 + Retry-After
//   limiter down    TICKET_LIMITER_FAILURE_POLICY (local: an in-memory bucket per node; closed: 503; open: allow)
//   not configured  REALTIME_TICKET_KEYS unset: 503 realtime_not_configured (the rest of the API is unaffected)

import { LimiterUnavailableError } from '@eventpulse/ratelimit';
import type { RateLimiter } from '@eventpulse/ratelimit';
import { keyHashPrefix, signTicket } from '@eventpulse/realtime-ticket';
import { bearerKey, hashKey, isReservedTenant } from '@eventpulse/tenant-auth';
import type { RealtimeConfig } from '../config.js';

export type TicketResult = 'ok' | 'rate_limited' | 'forbidden' | 'not_configured' | 'limiter_unavailable';

export interface IssueResponse {
  status: number;
  headers: Record<string, string>;
  body: Record<string, unknown>;
  result: TicketResult;
}

export const TICKET_LIMIT_PREFIX = 'ticket:';

export class TicketIssuer {
  constructor(
    private readonly cfg: RealtimeConfig,
    private readonly limiter: RateLimiter | null,
    private readonly now: () => number = Date.now,
  ) {}

  /** `tenant` comes from the guard; `authorization` is the same header the guard read (for kh). */
  async issue(tenant: string, authorization: string | undefined): Promise<IssueResponse> {
    if (isReservedTenant(tenant)) return refuse(403, 'Forbidden', 'reserved tenants cannot open realtime connections', 'forbidden');
    if (!this.cfg.keys) return refuse(503, 'Service Unavailable', 'realtime tickets are not configured on this node (REALTIME_TICKET_KEYS)', 'not_configured', { 'retry-after': '30' });
    const key = bearerKey(authorization);
    if (!key) return refuse(401, 'Unauthorized', 'missing API key', 'forbidden'); // unreachable behind the guard
    if (this.limiter && this.cfg.limiter.enabled) {
      try {
        const d = await this.limiter.consume(TICKET_LIMIT_PREFIX + tenant, { ratePerS: this.cfg.limiter.ratePerS, burst: this.cfg.limiter.burst });
        if (!d.allowed) {
          const retryS = Math.max(1, Math.ceil(d.retryAfterMs / 1000));
          return refuse(429, 'Too Many Requests', 'too many realtime tickets for this tenant', 'rate_limited', { 'retry-after': String(retryS) }, { retry_after_ms: d.retryAfterMs });
        }
      } catch (e) {
        if (e instanceof LimiterUnavailableError) return refuse(503, 'Service Unavailable', 'the ticket rate limiter is unavailable', 'limiter_unavailable', { 'retry-after': String(Math.max(1, e.retryAfterS)) });
        throw e;
      }
    }
    const { token, claims } = signTicket(this.cfg.keys, { tenant, kh: keyHashPrefix(hashKey(key)), ttlS: this.cfg.ttlS, now: Math.floor(this.now() / 1000) });
    return {
      status: 201,
      result: 'ok',
      headers: { 'cache-control': 'no-store' },
      body: { ticket: token, expires_at: new Date(claims.exp * 1000).toISOString(), ws_url: this.cfg.wsUrl, sse_url: this.cfg.sseUrl, heartbeat_ms: this.cfg.heartbeatMs },
    };
  }
}

function refuse(status: number, error: string, message: string, result: TicketResult, headers: Record<string, string> = {}, extra: Record<string, unknown> = {}): IssueResponse {
  const reason = result === 'ok' ? undefined : result === 'not_configured' ? 'realtime_not_configured' : result;
  return { status, result, headers: { 'cache-control': 'no-store', ...headers }, body: { statusCode: status, error, message, reason, ...extra } };
}
