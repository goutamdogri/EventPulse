// The connection handshake (plan step 1.3), the same for WS (in the `upgrade` handler, BEFORE the protocol switch, so
// a refusal is a plain HTTP status) and SSE (before the stream starts).
//
//   1 draining                  503 draining          a node being replaced takes no new connections. Checked first, so
//                                                     no ticket is spent: the edge retries the handshake on another
//                                                     instance (step 8, deploy/envoy/envoy.yaml realtime route)
//   2 node cap                  503 node_full         GW_MAX_CONNECTIONS (open + being admitted)
//   3 Origin                    403 origin            a browser Origin not in CORS_ORIGINS (no Origin: a non-browser client)
//   4 per-IP rate               429 rate_ip           GW_CONNECT_RATE_PER_IP
//   5 ticket                    401 bad_ticket|expired  signature, kid, audience, expiry, skew (packages/realtime-ticket)
//   6 reserved tenant           403 forbidden         __probe never gets a stream
//   7 per-tenant rate           429 rate_tenant       GW_CONNECT_RATE_PER_TENANT
//   8 per-tenant cap            429 tenant_connections  GW_MAX_CONN_PER_TENANT (open + being admitted)
//   9 single use                401 replayed          SET NX rt:jti:{jti} in the main Redis
//                               503 redis_down        Redis does not answer and TICKET_REPLAY_POLICY=closed. The ticket
//                                                     may still be spent (a SET that timed out here can run on Redis
//                                                     later), so the client fetches a NEW ticket after a 503
//
// Local checks first, Redis last: a refused or flooding client never costs a Redis round trip. Steps 2 and 8 hold a
// slot from the synchronous part until the session is registered or refused, so concurrent handshakes cannot overshoot
// the caps while step 9 awaits Redis. Ticket contents never reach a log: only the result and the tenant.

import { verifyTicket } from '@eventpulse/realtime-ticket';
import type { TicketClaims } from '@eventpulse/realtime-ticket';
import type { GatewayConfig } from '../config.js';
import { KeyedBuckets } from '../limits/buckets.js';
import type { ReplayGuard } from './replay-guard.js';

/**
 * packages/tenant-auth RESERVED_TENANTS, copied: that package brings Postgres into the image. handshake.spec.ts fails
 * if the two lists differ.
 */
export const RESERVED_TENANTS: readonly string[] = ['__probe'];
const isReservedTenant = (t: string) => RESERVED_TENANTS.includes(t);

export type HandshakeResult =
  | 'ok'
  | 'draining'
  | 'node_full'
  | 'origin'
  | 'rate_ip'
  | 'bad_ticket'
  | 'expired'
  | 'forbidden'
  | 'rate_tenant'
  | 'tenant_connections'
  | 'replayed'
  | 'redis_down';

export interface HandshakeInput {
  origin: string | undefined;
  ip: string;
  ticket: string | null;
  /** Claims of a verified SSE session cookie (aud realtime-session, step 5.4): used instead of the ticket. */
  session?: TicketClaims;
}

export type Admission =
  | { ok: true; claims: TicketClaims; /** Must be called once: the session registered, or the attempt abandoned. */ release: () => void; replayChecked: boolean }
  | { ok: false; result: Exclude<HandshakeResult, 'ok'>; status: number; message: string; retryAfterS?: number };

const REFUSALS: Record<Exclude<HandshakeResult, 'ok'>, { status: number; message: string }> = {
  draining: { status: 503, message: 'this node is shutting down, connect again' },
  node_full: { status: 503, message: 'this node is at its connection limit' },
  origin: { status: 403, message: 'origin not allowed' },
  rate_ip: { status: 429, message: 'too many connection attempts from this address' },
  bad_ticket: { status: 401, message: 'invalid ticket' },
  expired: { status: 401, message: 'ticket expired, fetch a new one' },
  forbidden: { status: 403, message: 'this tenant cannot open realtime connections' },
  rate_tenant: { status: 429, message: 'too many connection attempts for this tenant' },
  tenant_connections: { status: 429, message: 'too many open connections for this tenant' },
  replayed: { status: 401, message: 'ticket already used, fetch a new one' },
  redis_down: { status: 503, message: 'cannot verify the ticket right now, retry' },
};

export class Handshake {
  private readonly ipBuckets: KeyedBuckets;
  private readonly tenantBuckets: KeyedBuckets;
  private pending = 0;
  private readonly pendingByTenant = new Map<string, number>();

  constructor(
    private readonly cfg: GatewayConfig,
    private readonly replay: ReplayGuard,
    /** Open sessions: total and per tenant (the registry). */
    private readonly open: { size: number; countFor(tenant: string): number },
    private readonly isDraining: () => boolean,
    private readonly now: () => number = Date.now,
  ) {
    this.ipBuckets = new KeyedBuckets(cfg.limits.connectPerIp, 50_000, now);
    this.tenantBuckets = new KeyedBuckets(cfg.limits.connectPerTenant, 50_000, now);
  }

  originAllowed(origin: string | undefined): boolean {
    if (origin === undefined) return true;
    const o = origin.toLowerCase().replace(/\/$/, '');
    return this.cfg.corsOrigins.includes('*') || this.cfg.corsOrigins.includes(o);
  }

  async admit(i: HandshakeInput): Promise<Admission> {
    const no = (result: Exclude<HandshakeResult, 'ok'>, retryAfterMs?: number): Admission => ({
      ok: false,
      result,
      ...REFUSALS[result],
      ...(retryAfterMs !== undefined ? { retryAfterS: Math.max(1, Math.ceil(retryAfterMs / 1000)) } : {}),
    });
    if (this.isDraining()) return no('draining', 1_000);
    if (this.open.size + this.pending >= this.cfg.limits.maxConnections) return no('node_full', 5_000);
    if (!this.originAllowed(i.origin)) return no('origin');
    const ip = this.ipBuckets.take(i.ip);
    if (!ip.ok) return no('rate_ip', ip.retryAfterMs);
    // SSE reconnect (step 5.4): a valid session cookie stands in for the ticket. It was issued only after a ticket of
    // this tenant passed every check, including single use, so the replay check is not repeated for it.
    const v = i.session ? ({ ok: true, claims: i.session } as const) : verifyTicket(this.cfg.tickets.keys, i.ticket, { now: Math.floor(this.now() / 1000), skewS: this.cfg.tickets.skewS });
    if (!v.ok) return no(v.reason === 'expired' || v.reason === 'not_yet_valid' ? 'expired' : 'bad_ticket');
    const tenant = v.claims.tid;
    if (isReservedTenant(tenant)) return no('forbidden');
    const tr = this.tenantBuckets.take(tenant);
    if (!tr.ok) return no('rate_tenant', tr.retryAfterMs);
    if (this.open.countFor(tenant) + (this.pendingByTenant.get(tenant) ?? 0) >= this.cfg.limits.maxConnPerTenant) return no('tenant_connections', 5_000);

    // Hold the slot across the Redis round trip.
    this.pending++;
    this.pendingByTenant.set(tenant, (this.pendingByTenant.get(tenant) ?? 0) + 1);
    let released = false;
    const release = () => {
      if (released) return;
      released = true;
      this.pending--;
      const n = (this.pendingByTenant.get(tenant) ?? 1) - 1;
      if (n <= 0) this.pendingByTenant.delete(tenant);
      else this.pendingByTenant.set(tenant, n);
    };

    let replayChecked = !!i.session;
    if (this.cfg.tickets.singleUse && !i.session) {
      // Outlive the ticket (plus the skew) so it cannot be presented again while still valid.
      const ttlMs = (v.claims.exp - Math.floor(this.now() / 1000) + this.cfg.tickets.skewS + 1) * 1000;
      const c = await this.replay.claim(v.claims.jti, ttlMs);
      if (c === 'replayed') {
        release();
        return no('replayed');
      }
      if (c === 'unavailable') {
        if (this.cfg.tickets.replayPolicy === 'closed') {
          release();
          return no('redis_down', 1_000);
        }
      } else replayChecked = true;
      // Re-check after the await: the node may have started draining meanwhile.
      if (this.isDraining()) {
        release();
        return no('draining', 1_000);
      }
    }
    return { ok: true, claims: v.claims, release, replayChecked };
  }

  stats() {
    return { pending: this.pending, ip_buckets: this.ipBuckets.size, tenant_buckets: this.tenantBuckets.size };
  }
}
