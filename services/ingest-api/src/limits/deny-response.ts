// S5-F3 (step 5): the 429 / 413 contract of POST /v1/events, written without Nest or JSON.stringify per request.
//
// 429  Retry-After: ceil(retry_after_ms / 1000), at least 1 (delta-seconds)
//      RateLimit-Limit: burst   RateLimit-Remaining: 0   RateLimit-Reset: seconds until the bucket is full
//      RateLimit-Policy: <burst>;w=<ceil(burst / rate)>              (IETF draft-ietf-httpapi-ratelimit-headers names)
//      { statusCode, error: "rate_limited", message, limit: { rate_per_s, burst }, retry_after_ms }
// 413  { statusCode, error: "payload_too_large", message, max_payload_bytes }, Connection: close
//
// Allowed responses carry RateLimit-Remaining only (from the decision; in lease mode: this node's local balance).
import type { Response } from 'express';
import type { Decision } from '@eventpulse/ratelimit';

export interface RateLimits {
  rate_per_s: number;
  burst: number;
}

/** Retry-After in delta-seconds: ceil(ms / 1000), at least 1. */
export const retryAfterSeconds = (ms: number) => Math.max(1, Math.ceil(ms / 1000));

/** `<burst>;w=<window s>`: the window in which `burst` requests may be spent, burst / rate rounded up (at least 1). */
export const rateLimitPolicy = (l: RateLimits) => `${l.burst};w=${Math.max(1, Math.ceil(l.burst / l.rate_per_s))}`;

interface Prepared {
  prefix: string;
  policy: string;
  limit: string;
}

const JSON_TYPE = 'application/json; charset=utf-8';

/** Bodies and headers that only depend on (tenant, rate, burst) are built once per tenant limits. */
export class DenyResponses {
  private readonly cache = new Map<string, Prepared>();
  constructor(private readonly maxEntries = 10_000) {}

  private prepared(tenant: string, l: RateLimits): Prepared {
    const k = `${tenant}\u0000${l.rate_per_s}\u0000${l.burst}`;
    let p = this.cache.get(k);
    if (!p) {
      const head = JSON.stringify({ statusCode: 429, error: 'rate_limited', message: `tenant ${tenant} is over its rate limit`, limit: { rate_per_s: l.rate_per_s, burst: l.burst } });
      p = { prefix: `${head.slice(0, -1)},"retry_after_ms":`, policy: rateLimitPolicy(l), limit: String(l.burst) };
      if (this.cache.size >= this.maxEntries) this.cache.clear(); // limits change rarely; a full map means churn
      this.cache.set(k, p);
    }
    return p;
  }

  /** The 429. `retryAfterMs` -1 (cost above the burst: never) cannot happen with cost 1; it is answered as 1 s. */
  tooMany(res: Response, tenant: string, l: RateLimits, d: Pick<Decision, 'retryAfterMs' | 'resetMs'>): void {
    const p = this.prepared(tenant, l);
    const ms = d.retryAfterMs < 0 ? 1_000 : d.retryAfterMs;
    const body = `${p.prefix}${ms}}`;
    res.writeHead(429, {
      'Content-Type': JSON_TYPE,
      'Content-Length': Buffer.byteLength(body),
      'Retry-After': String(retryAfterSeconds(ms)),
      'RateLimit-Limit': p.limit,
      'RateLimit-Remaining': '0',
      'RateLimit-Reset': String(Math.max(1, Math.ceil(d.resetMs / 1000))),
      'RateLimit-Policy': p.policy,
    });
    res.end(body);
  }
}

export function payloadTooLarge(res: Response, len: number, max: number): void {
  const body = JSON.stringify({ statusCode: 413, error: 'payload_too_large', message: `body of ${len} bytes exceeds max_payload_bytes ${max}`, max_payload_bytes: max });
  res.writeHead(413, { 'Content-Type': JSON_TYPE, 'Content-Length': Buffer.byteLength(body), Connection: 'close' }); // never read a refused body
  res.end(body);
}

/** Denials are not logged one per request: 1 in `sample` (0 = never), and at most one line per tenant per second. */
export class DenyLog {
  private readonly perTenant = new Map<string, { n: number; last: number }>();
  constructor(
    private readonly sample: number,
    private readonly write: (line: string) => void,
    private readonly clock: () => number = Date.now,
  ) {}

  denied(tenant: string, what: string): void {
    if (this.sample <= 0) return;
    let s = this.perTenant.get(tenant);
    if (!s) {
      if (this.perTenant.size >= 10_000) this.perTenant.clear();
      s = { n: 0, last: -Infinity };
      this.perTenant.set(tenant, s);
    }
    s.n++;
    if ((s.n - 1) % this.sample !== 0) return; // the 1st, the (sample+1)th, ...
    const now = this.clock();
    if (now - s.last < 1_000) return;
    s.last = now;
    this.write(`tenant ${tenant} denied (${what}); ${s.n} denials of this tenant so far`);
  }
}
