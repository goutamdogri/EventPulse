// In-process token buckets (plan step 1.5): per-tenant and per-IP handshake rates, per-connection client frame rate.
// Per node on purpose: they protect THIS process; the cross-node bound on a tenant is the ticket issuance rate in
// query-api (Redis, shared) times nodes. Synchronous and allocation-light: they run in the upgrade handler and on every
// client frame. Keyed buckets are bounded (oldest dropped first), so a flood of distinct IPs cannot grow memory.

import type { Rate } from '../config.js';

export class TokenBucket {
  private tokens: number;
  private last: number;

  constructor(
    private readonly rate: Rate,
    private readonly now: () => number = Date.now,
  ) {
    this.tokens = rate.burst;
    this.last = now();
  }

  /** Take one token; false when empty. */
  take(): boolean {
    this.refill();
    if (this.tokens < 1) return false;
    this.tokens -= 1;
    return true;
  }

  /** ms until one token is back (0 when one is available). */
  retryAfterMs(): number {
    this.refill();
    return this.tokens >= 1 ? 0 : Math.ceil(((1 - this.tokens) / this.rate.ratePerS) * 1000);
  }

  /** True when the bucket is full again (an idle key can be forgotten). */
  full(): boolean {
    this.refill();
    return this.tokens >= this.rate.burst;
  }

  private refill(): void {
    const t = this.now();
    if (t > this.last) {
      this.tokens = Math.min(this.rate.burst, this.tokens + ((t - this.last) / 1000) * this.rate.ratePerS);
      this.last = t;
    }
  }
}

export class KeyedBuckets {
  private readonly buckets = new Map<string, TokenBucket>();

  constructor(
    private readonly rate: Rate,
    private readonly maxKeys = 50_000,
    private readonly now: () => number = Date.now,
  ) {}

  /** { ok } or the ms until the key may try again. */
  take(key: string): { ok: true } | { ok: false; retryAfterMs: number } {
    let b = this.buckets.get(key);
    if (!b) {
      if (this.buckets.size >= this.maxKeys) this.evict();
      b = new TokenBucket(this.rate, this.now);
      this.buckets.set(key, b);
    }
    return b.take() ? { ok: true } : { ok: false, retryAfterMs: b.retryAfterMs() };
  }

  get size(): number {
    return this.buckets.size;
  }

  /** Drop full buckets (idle keys); if none is full, the oldest inserted. */
  private evict(): void {
    for (const [k, b] of this.buckets) {
      if (b.full()) this.buckets.delete(k);
    }
    if (this.buckets.size >= this.maxKeys) {
      const oldest = this.buckets.keys().next().value;
      if (oldest !== undefined) this.buckets.delete(oldest);
    }
  }
}
