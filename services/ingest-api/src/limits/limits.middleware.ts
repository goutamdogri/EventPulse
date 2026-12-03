// S5-F1 (step 4): the per-tenant limit check of POST /v1/events, BEFORE the body is read or parsed.
//
//   metrics middleware -> [this] -> JSON body parser (per-request limit) -> Nest (ApiKeyGuard sees req.tenantId)
//
//   1. authenticate      bearer key -> tenant (the cached KeyResolver)                       401 unauthorized
//   2. tenant limits     TenantConfig (cfg:{tenant} cache) .limits; no tenant store -> the defaults
//                        unknown tenant: 401 with AUTH_SOURCE=postgres, defaults with env keys
//                        store failing -> next(err): 503 tenant_store_unavailable (exceptions filter)
//   3. payload cap       Content-Length > max_payload_bytes -> 413 now, nothing read; chunked: the body parser
//                        gets the tenant's limit (req.maxPayloadBytes) and answers 413 while streaming
//   4. limiter           token bucket rl:tb:{tenant} (rate_per_s, burst), cost 1            429 + Retry-After
//                        Redis failing -> let through (fail open) and count it; the policy is step 6
//
// RATE_LIMIT_ENABLED=false skips 4 only (the payload cap is part of the same requirement).
// The 429 here is the minimal contract (status, Retry-After, error code); step 5 adds the RateLimit-* headers and
// per-tenant counting.
import type { NextFunction, Request, Response } from 'express';
import { UnauthorizedError, authenticate } from '@eventpulse/tenant-auth';
import type { KeyResolver } from '@eventpulse/tenant-auth';
import { DEFAULT_TENANT_LIMITS } from '@eventpulse/tenant-config';
import type { EffectiveLimits } from '@eventpulse/tenant-config';
import type { RateLimiter } from '@eventpulse/ratelimit';
import type { LimitedRequest } from './body-limit.js';
import type { LimitMetrics, LimitOutcome } from './limit-metrics.js';

export type TenantLimits = Pick<EffectiveLimits, 'rate_per_s' | 'burst' | 'max_payload_bytes'>;

export interface LimitsDeps {
  resolver: KeyResolver;
  /** The tenant's effective limits; null = unknown tenant; undefined function = no tenant store (defaults). */
  limitsOf?: (tenant: string) => Promise<TenantLimits | null>;
  /** postgres: an unknown tenant is refused (keys belong to tenants); env: static keys get the defaults. */
  unknownTenant: 'reject' | 'defaults';
  limiter?: RateLimiter;
  enabled: boolean;
  /** BODY_LIMIT in bytes: the hard ceiling of any tenant's max_payload_bytes. */
  bodyLimitBytes: number;
  metrics?: LimitMetrics;
  /** Paths checked (POST only). */
  paths?: readonly string[];
  onLimiterError?: (e: unknown) => void;
}

const DEFAULTS: TenantLimits = DEFAULT_TENANT_LIMITS;

/** Retry-After in delta-seconds: ceil(ms / 1000), at least 1. */
export const retryAfterSeconds = (ms: number) => Math.max(1, Math.ceil(ms / 1000));

export function limitsMiddleware(d: LimitsDeps) {
  const paths = new Set(d.paths ?? ['/v1/events']);
  return async (req: Request, res: Response, next: NextFunction) => {
    if (req.method !== 'POST' || !paths.has(req.path)) return next();
    const t0 = process.hrtime.bigint();
    const done = (o: LimitOutcome) => d.metrics?.checkSeconds.labels(o).observe(Number(process.hrtime.bigint() - t0) / 1e9);
    const r = req as LimitedRequest;
    try {
      // 1. who
      let tenant: string;
      try {
        tenant = await authenticate(d.resolver, req.headers.authorization);
      } catch (e) {
        if (!(e instanceof UnauthorizedError)) throw e;
        done('unauthorized');
        return res.status(401).json({ statusCode: 401, error: 'Unauthorized', message: e.message });
      }
      r.tenantId = tenant;

      // 2. its limits
      let limits: TenantLimits | null = d.limitsOf ? await d.limitsOf(tenant) : DEFAULTS;
      if (!limits) {
        if (d.unknownTenant === 'reject') {
          done('unauthorized');
          return res.status(401).json({ statusCode: 401, error: 'Unauthorized', message: 'unknown tenant' });
        }
        limits = DEFAULTS;
      }

      // 3. payload cap, by header (nothing read)
      const max = Math.min(limits.max_payload_bytes, d.bodyLimitBytes);
      r.maxPayloadBytes = max;
      const len = Number(req.headers['content-length']);
      if (Number.isFinite(len) && len > max) {
        d.metrics?.payloadRejected.labels(tenant, 'header').inc();
        done('payload_too_large');
        res.setHeader('Connection', 'close'); // do not read a body we refused
        return res.status(413).json({ statusCode: 413, error: 'payload_too_large', message: `body of ${len} bytes exceeds max_payload_bytes ${max}`, max_payload_bytes: max });
      }

      // 4. rate
      if (!d.enabled || !d.limiter) {
        done('disabled');
        return next();
      }
      let decision;
      try {
        decision = await d.limiter.consume(tenant, { ratePerS: limits.rate_per_s, burst: limits.burst });
      } catch (e) {
        d.metrics?.limiterErrors.inc();
        d.onLimiterError?.(e);
        done('limiter_error');
        return next(); // fail open until the step-6 failure policy
      }
      if (!decision.allowed) {
        done('rate_limited');
        const ms = decision.retryAfterMs < 0 ? 1_000 : decision.retryAfterMs;
        res.setHeader('Retry-After', String(retryAfterSeconds(ms)));
        return res.status(429).json({ statusCode: 429, error: 'rate_limited', message: `tenant ${tenant} is over its rate limit`, retry_after_ms: ms });
      }
      done('allowed');
      return next();
    } catch (e) {
      done('store_error');
      return next(e);
    }
  };
}
