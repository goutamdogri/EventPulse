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
//                        Redis failing -> the ResilientLimiter's policy (step 6, ADR 0016): local / open decide
//                        here; closed throws LimiterUnavailableError -> 503 limiter_unavailable (exceptions filter).
//                        Any other limiter error (a bug) still lets the request through and is counted.
//   5. bulkhead          S5-F10: limits.max_inflight requests in flight per tenant on this node  429 reason=inflight
//   (0. node guard       INGEST_MAX_INFLIGHT on the node, before auth                            503 node_overloaded)
//
// RATE_LIMIT_ENABLED=false skips 4 only (the payload cap is part of the same requirement).
// S5-F3 (step 5): the 429 / 413 contract (deny-response.ts: Retry-After + RateLimit-* headers, pre-serialized
// bodies), per-tenant counters (ep_ratelimit_requests_total / _denied_total) and durable usage counters in Redis
// (allowed = passed this check, denied = 429, payload = 413), sampled deny logs.
import type { NextFunction, Request, Response } from 'express';
import { UnauthorizedError, authenticate } from '@eventpulse/tenant-auth';
import type { KeyResolver } from '@eventpulse/tenant-auth';
import { DEFAULT_TENANT_LIMITS } from '@eventpulse/tenant-config';
import type { EffectiveLimits } from '@eventpulse/tenant-config';
import { LimiterUnavailableError } from '@eventpulse/ratelimit';
import type { RateLimiter } from '@eventpulse/ratelimit';
import type { UsageField } from '@eventpulse/ratelimit';
import type { LimitedRequest } from './body-limit.js';
import type { LimitMetrics, LimitOutcome } from './limit-metrics.js';
import { DenyLog, DenyResponses, payloadTooLarge } from './deny-response.js';
import { inflightResponse, nodeOverloadedResponse, releaseOnClose } from './bulkhead.js';
import type { NodeGuard, TenantBulkhead } from './bulkhead.js';

export { retryAfterSeconds } from './deny-response.js';

export type TenantLimits = Pick<EffectiveLimits, 'rate_per_s' | 'burst' | 'max_payload_bytes'> & Partial<Pick<EffectiveLimits, 'max_inflight'>>;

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
  /** Durable per-tenant counters (UsageRecorder.record): synchronous, never throws. */
  usage?: { record(tenant: string, field: UsageField): void };
  /** Sampled deny logging (DENY_LOG_SAMPLE). */
  denyLog?: DenyLog;
  /** S5-F10: node-wide in-flight cap (INGEST_MAX_INFLIGHT) -> 503 node_overloaded, before anything else. */
  nodeGuard?: NodeGuard;
  /** S5-F10: per-tenant in-flight cap (limits.max_inflight) -> 429 inflight, after the rate check. */
  bulkhead?: TenantBulkhead;
  /** Retry-After of the node guard's 503 (RETRY_AFTER_S). */
  retryAfterS?: number;
}

const DEFAULTS: TenantLimits = DEFAULT_TENANT_LIMITS;

export function limitsMiddleware(d: LimitsDeps) {
  const paths = new Set(d.paths ?? ['/v1/events']);
  const deny = new DenyResponses();
  return async (req: Request, res: Response, next: NextFunction) => {
    if (req.method !== 'POST' || !paths.has(req.path)) return next();
    const t0 = process.hrtime.bigint();
    // S5-F10: ONE end-of-response hook per request (finish or close, once): the per-tenant latency the isolation
    // bound is stated on, and the node guard / bulkhead slots this request holds. One closure, not one per concern:
    // this runs for every request, floods included.
    const held: { guard: boolean; tenantSlot: string | null } = { guard: false, tenantSlot: null };
    releaseOnClose(res, () => {
      d.metrics?.observeRequest((req as LimitedRequest).tenantId, res.statusCode, Number(process.hrtime.bigint() - t0) / 1e9);
      if (held.guard) d.nodeGuard?.release();
      if (held.tenantSlot !== null) d.bulkhead?.release(held.tenantSlot);
    });
    // S5-F10: protect the node itself first (no tenant work at all when it is full).
    if (d.nodeGuard) {
      if (!d.nodeGuard.tryAcquire()) {
        d.metrics?.nodeShed.inc();
        return nodeOverloadedResponse(res, d.nodeGuard.max, d.retryAfterS ?? 1);
      }
      held.guard = true;
    }
    const done = (o: LimitOutcome) => d.metrics?.checkSeconds.labels(o).observe(Number(process.hrtime.bigint() - t0) / 1e9);
    const r = req as LimitedRequest;
    const passed = (tenant: string) => {
      d.metrics?.allowed(tenant);
      d.usage?.record(tenant, 'allowed');
    };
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
        d.metrics?.payload(tenant, 'header');
        d.usage?.record(tenant, 'payload');
        d.denyLog?.denied(tenant, `payload ${len} > ${max} bytes`);
        done('payload_too_large');
        return payloadTooLarge(res, len, max);
      }

      // 4. rate
      if (!d.enabled || !d.limiter) {
        passed(tenant);
        done('disabled');
        return next();
      }
      let decision;
      try {
        decision = await d.limiter.consume(tenant, { ratePerS: limits.rate_per_s, burst: limits.burst });
      } catch (e) {
        if (e instanceof LimiterUnavailableError) {
          done('limiter_unavailable');
          return next(e); // 503 + Retry-After: load shedding, not the tenant's policy
        }
        d.metrics?.limiterErrors.inc();
        d.onLimiterError?.(e);
        passed(tenant);
        done('limiter_error');
        return next(); // fail open until the step-6 failure policy
      }
      if (!decision.allowed) {
        d.metrics?.deny(tenant, 'rate');
        d.usage?.record(tenant, 'denied');
        d.denyLog?.denied(tenant, `rate ${limits.rate_per_s}/s burst ${limits.burst}`);
        done('rate_limited');
        return deny.tooMany(res, tenant, limits, decision);
      }
      // 5. bulkhead: this tenant's requests in flight on this node (a token was spent: a refused request is a request)
      if (d.bulkhead && limits.max_inflight) {
        const b = d.bulkhead;
        if (!b.tryAcquire(tenant, limits.max_inflight)) {
          d.metrics?.deny(tenant, 'inflight');
          d.usage?.record(tenant, 'denied');
          d.denyLog?.denied(tenant, `inflight ${limits.max_inflight}`);
          done('inflight');
          return inflightResponse(res, tenant, limits.max_inflight);
        }
        held.tenantSlot = tenant;
      }
      if (decision.remaining >= 0) res.setHeader('RateLimit-Remaining', String(decision.remaining)); // -1: fail open, unknown
      passed(tenant);
      done('allowed');
      return next();
    } catch (e) {
      done('store_error');
      return next(e);
    }
  };
}
