// S5-F8 (step 9a): the per-tenant OUTBOUND action rate limit (alert storms, R11): a token bucket on act:{tenant} with
// the tenant's action_rate_per_min (burst = one minute of it), through the step-6 ResilientLimiter with policy OPEN
// (ADR 0016): an alert must never be dropped because Redis is down; the notifier's per-tenant concurrency caps (9c)
// still bound a storm. Under the limit -> pending; over it -> suppressed (recorded, summarized by a storm action).
import type { Pool } from 'pg';
import { LimiterUnavailableError } from '@eventpulse/ratelimit';
import type { RateLimiter } from '@eventpulse/ratelimit';
import { DEFAULT_TENANT_LIMITS } from '@eventpulse/tenant-config';

export class ActionLimiter {
  private readonly rates = new Map<string, { rate: number; at: number }>();

  constructor(
    private readonly limiter: RateLimiter,
    private readonly pool: Pick<Pool, 'query'>,
    private readonly cacheMs = 60_000,
    private readonly now: () => number = Date.now,
  ) {}

  /** action_rate_per_min of the tenant (tenant_limits, else the default), cached cacheMs. */
  async rateOf(tenant: string): Promise<number> {
    const c = this.rates.get(tenant);
    if (c && this.now() - c.at < this.cacheMs) return c.rate;
    let rate = DEFAULT_TENANT_LIMITS.action_rate_per_min;
    try {
      const r = await this.pool.query('SELECT action_rate_per_min FROM tenant_limits WHERE tenant_id = $1', [tenant]);
      if (r.rows[0]) rate = Number(r.rows[0].action_rate_per_min);
    } catch {
      if (c) return c.rate; // Postgres hiccup: keep what we knew
    }
    if (this.rates.size > 10_000) this.rates.clear();
    this.rates.set(tenant, { rate, at: this.now() });
    return rate;
  }

  /** One action of this tenant: true = within its rate. */
  async allow(tenant: string): Promise<boolean> {
    const rate = await this.rateOf(tenant);
    try {
      const d = await this.limiter.consume(`act:${tenant}`, { ratePerS: Math.max(0.001, Math.round((rate / 60) * 1000) / 1000), burst: Math.max(1, rate) });
      return d.allowed;
    } catch (e) {
      if (e instanceof LimiterUnavailableError) return false; // only with LIMITER_FAILURE_POLICY=closed (not the default)
      throw e;
    }
  }
}
