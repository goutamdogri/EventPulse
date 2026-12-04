// S5-F8 (step 9b): what a delivery attempt's result means. Pure.
//
//   2xx                                     success
//   408, 429, 5xx, timeouts, connection     transient (429 / 503: honor Retry-After)
//   3xx                                     followed by the deliverer (step 10, each hop re-validated); a 3xx that
//                                           reaches here is permanent: too_many_redirects / redirect_without_location
//   ssrf_blocked                            permanent (step 10): the destination, a redirect's or what DNS answered
//                                           at connect time is not allowed
//   410                                     permanent, gone: counts toward disabling the endpoint
//   other 4xx                               permanent
export type DeliveryError = 'timeout' | 'connect_timeout' | 'connection' | 'too_large_headers' | 'ssrf_blocked';

/** S5-F9: what the SSRF guard refused, for the audit row and the metric. */
export interface SsrfBlock {
  stage: 'connect' | 'redirect';
  reason: string;
  url: string;
  ips: string[];
}

export interface DeliveryResult {
  status?: number;
  error?: DeliveryError;
  errorMessage?: string;
  /** Raw Retry-After header, if any. */
  retryAfter?: string;
  /** The response body was longer than WEBHOOK_MAX_RESPONSE_BYTES: read up to the cap, then the request aborted. */
  truncated?: boolean;
  bytesRead?: number;
  durationMs: number;
  /** Redirects followed before this result. */
  redirects?: number;
  /** A 3xx that was not followed: more than WEBHOOK_MAX_REDIRECTS, or no Location. */
  redirectStop?: 'too_many' | 'no_location';
  ssrf?: SsrfBlock;
}

export type Outcome =
  | { kind: 'success' }
  | { kind: 'transient'; reason: string; retryAfterMs?: number }
  | { kind: 'permanent'; reason: string; gone?: boolean };

/** Retry-After: delta-seconds or an HTTP-date; ms from now, or undefined if absent / unparsable. */
export function parseRetryAfter(v: string | undefined, now = Date.now()): number | undefined {
  if (v === undefined || v.trim() === '') return undefined;
  if (/^\d+$/.test(v.trim())) return Number(v.trim()) * 1000;
  const t = Date.parse(v);
  return Number.isFinite(t) ? Math.max(0, t - now) : undefined;
}

export function classify(r: DeliveryResult, now = Date.now()): Outcome {
  if (r.error === 'ssrf_blocked') return { kind: 'permanent', reason: 'ssrf_blocked' };
  if (r.status === undefined) return { kind: 'transient', reason: r.error ?? 'connection' };
  const s = r.status;
  if (s >= 200 && s < 300) return { kind: 'success' };
  if (s === 429 || s === 503) return { kind: 'transient', reason: `http_${s}`, retryAfterMs: parseRetryAfter(r.retryAfter, now) };
  if (s === 408 || s >= 500) return { kind: 'transient', reason: `http_${s}` };
  if (s >= 300 && s < 400) return { kind: 'permanent', reason: r.redirectStop === 'too_many' ? 'too_many_redirects' : r.redirectStop === 'no_location' ? 'redirect_without_location' : 'redirect_not_followed' };
  if (s === 410) return { kind: 'permanent', reason: 'http_410', gone: true };
  return { kind: 'permanent', reason: `http_${s}` };
}

/** The outcome label of ep_notifier_attempts_total. */
export const outcomeLabel = (o: Outcome) => (o.kind === 'success' ? 'success' : o.kind);
