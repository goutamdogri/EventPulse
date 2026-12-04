// S5-F8 (step 9c): where a failed or held-back action goes next. Pure.
//
//   permanent (3xx, 4xx but 408 / 429, 410)  -> dlq  (PERMANENT_DELIVERY)
//   transient (408, 429, 5xx, timeout, conn) -> packages/retry route(): tier k+1 of actions.retry.1..N with
//                                              not_before = now + full-jitter(delay of that tier), raised to the
//                                              receiver's Retry-After if that is later; after tier N -> dlq
//   older than ACTION_MAX_AGE_MS              -> dlq expired (checked before any attempt)
//   deferred (breaker open, endpoint / tenant cap full) -> actions.retry.1 with not_before, WITHOUT an attempt
//
// Tier attempts travel in the header notifier.tier_attempts (retry.attempt cannot say 0: a deferral from the main
// topic has used none).
import { RETRY_HEADERS, originalHeaders, route, truncate, validTimestamp } from '@eventpulse/retry';
import type { Headers, Origin, TierPolicy } from '@eventpulse/retry';
import type { Outcome } from './classify.js';

export const NOTIFIER_HEADERS = {
  tierAttempts: 'notifier.tier_attempts',
  deferred: 'notifier.deferred',
  deferrals: 'notifier.deferrals',
} as const;

export type Next =
  | { kind: 'retry'; tier: number; topic: string; notBefore: number; tierAttempts: number }
  | { kind: 'dlq'; errorClass: 'PERMANENT_DELIVERY' | 'TRANSIENT_DELIVERY'; code: string; message: string };

export function afterFailure(o: Exclude<Outcome, { kind: 'success' }>, tierAttempts: number, policy: TierPolicy, now: number, message = '', rand: () => number = Math.random): Next {
  if (o.kind === 'permanent') return { kind: 'dlq', errorClass: 'PERMANENT_DELIVERY', code: o.reason, message };
  const r = route(tierAttempts, 'TRANSIENT_DELIVERY', policy, now, rand);
  if (r.kind !== 'retry') return { kind: 'dlq', errorClass: 'TRANSIENT_DELIVERY', code: `${o.reason}_exhausted`, message };
  const notBefore = o.retryAfterMs !== undefined ? Math.max(r.notBefore, now + o.retryAfterMs) : r.notBefore;
  return { kind: 'retry', tier: r.tier, topic: r.topic, notBefore, tierAttempts: r.attempt };
}

export const expired = (createdAt: number, maxAgeMs: number, now: number) => maxAgeMs > 0 && now - createdAt > maxAgeMs;

/** What a message on a retry tier carries: tier attempts used, when it is due, where it was first consumed. */
export interface TierState {
  tierAttempts: number;
  notBefore: number;
  origin: Origin | null;
  deferrals: number;
}

const header = (h: Record<string, unknown> | undefined, name: string): string | undefined => {
  const v = h?.[name];
  const one = Array.isArray(v) ? v[0] : v;
  if (one === undefined || one === null) return undefined;
  return Buffer.isBuffer(one) ? one.toString('utf8') : String(one);
};

export function readTierState(h: Record<string, unknown> | undefined): TierState {
  const n = (k: string) => Number(header(h, k));
  const ta = n(NOTIFIER_HEADERS.tierAttempts);
  const nb = n(RETRY_HEADERS.notBefore);
  const topic = header(h, RETRY_HEADERS.originalTopic);
  const partition = n(RETRY_HEADERS.originalPartition);
  const offset = header(h, RETRY_HEADERS.originalOffset);
  const firstFailedAt = header(h, RETRY_HEADERS.firstFailedAt);
  const timestamp = validTimestamp(header(h, RETRY_HEADERS.originalTimestamp));
  const df = n(NOTIFIER_HEADERS.deferrals);
  return {
    tierAttempts: Number.isInteger(ta) && ta >= 0 ? ta : 0,
    notBefore: Number.isFinite(nb) ? nb : 0,
    origin: topic && Number.isInteger(partition) && offset && firstFailedAt ? { topic, partition, offset, firstFailedAt, ...(timestamp ? { timestamp } : {}) } : null,
    deferrals: Number.isInteger(df) && df >= 0 ? df : 0,
  };
}

/** Headers of the record on the next tier: the original ones + retry.* (origin kept) + notifier.*. */
export function tierHeaders(original: Record<string, unknown> | undefined, next: { notBefore: number; tierAttempts: number }, origin: Origin, failure: { code: string; message: string } | null, deferred: { reason: string; count: number } | null): Headers {
  const h: Headers = {
    ...originalHeaders(original),
    [RETRY_HEADERS.attempt]: String(Math.max(1, next.tierAttempts)),
    [RETRY_HEADERS.notBefore]: String(next.notBefore),
    [RETRY_HEADERS.originalTopic]: origin.topic,
    [RETRY_HEADERS.originalPartition]: String(origin.partition),
    [RETRY_HEADERS.originalOffset]: origin.offset,
    [RETRY_HEADERS.firstFailedAt]: origin.firstFailedAt,
    ...(origin.timestamp ? { [RETRY_HEADERS.originalTimestamp]: origin.timestamp } : {}),
    [NOTIFIER_HEADERS.tierAttempts]: String(next.tierAttempts),
  };
  if (failure) {
    h[RETRY_HEADERS.lastErrorClass] = 'TRANSIENT_DELIVERY';
    h[RETRY_HEADERS.lastErrorCode] = failure.code;
    h[RETRY_HEADERS.lastErrorMessage] = truncate(failure.message, 1024);
  }
  delete h[NOTIFIER_HEADERS.deferred];
  if (deferred) {
    h[NOTIFIER_HEADERS.deferred] = deferred.reason;
    h[NOTIFIER_HEADERS.deferrals] = String(deferred.count);
  }
  return h;
}
