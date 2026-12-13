// Every open session of this node: counts per tenant (the per-tenant connection cap), lookups by key hash (revocation)
// and by tenant, and the gauges.

import type { GatewayMetrics } from '../metrics.js';
import type { Session } from './session.js';

export class SessionRegistry {
  private readonly sessions = new Set<Session>();
  private readonly byTenant = new Map<string, Set<Session>>();

  constructor(private readonly metrics: GatewayMetrics) {}

  get size(): number {
    return this.sessions.size;
  }

  countFor(tenant: string): number {
    return this.byTenant.get(tenant)?.size ?? 0;
  }

  add(s: Session): void {
    if (this.sessions.has(s)) return;
    this.sessions.add(s);
    let set = this.byTenant.get(s.tenant);
    if (!set) this.byTenant.set(s.tenant, (set = new Set()));
    set.add(s);
    this.metrics.connections.labels(s.kind).inc();
    this.metrics.tenantConnections.labels(this.metrics.tenants.label(s.tenant)).inc();
  }

  /** Called once when the transport is gone (client or server closed it). */
  remove(s: Session): void {
    if (!this.sessions.delete(s)) return;
    const set = this.byTenant.get(s.tenant);
    set?.delete(s);
    if (set && set.size === 0) this.byTenant.delete(s.tenant);
    this.metrics.connections.labels(s.kind).dec();
    this.metrics.tenantConnections.labels(this.metrics.tenants.label(s.tenant)).dec();
    // by channel (until step 10 every one was counted down as aggregates, so ep_gw_subscriptions{channel="alerts"} only grew)
    for (const f of s.subs.values()) this.metrics.subscriptions.labels(f.channel).dec();
    s.subs.clear();
  }

  all(): IterableIterator<Session> {
    return this.sessions.values();
  }

  /** Sessions opened with an API key whose sha256 hex starts with the session's kh. */
  byKeyHash(keyHashHex: string): Session[] {
    const h = keyHashHex.toLowerCase();
    return [...this.sessions].filter((s) => h.startsWith(s.kh));
  }

  ofTenant(tenant: string): Session[] {
    return [...(this.byTenant.get(tenant) ?? [])];
  }

  stats() {
    let subs = 0;
    const transports: Record<string, number> = { ws: 0, sse: 0 };
    for (const s of this.sessions) {
      subs += s.subs.size;
      transports[s.kind]++;
    }
    return { sessions: this.sessions.size, tenants: this.byTenant.size, subscriptions: subs, transports };
  }
}
