// The limiter interface (S5-F2): every algorithm, Redis-backed or in-memory, is a drop-in RateLimiter.

export const ALGORITHMS = ['token', 'fixed', 'sliding', 'sliding-log'] as const;
/** The bucket algorithms (LIMITER_ALGORITHM). */
export type Algorithm = (typeof ALGORITHMS)[number];
/** What a RateLimiter reports: a bucket algorithm, or 'lease' (the two-level token-bucket limiter, step 3b). */
export type LimiterKind = Algorithm | 'lease';

/**
 * A tenant's limit. Token bucket: refill ratePerS, capacity burst. Window algorithms: limit per window =
 * floor(ratePerS x windowMs / 1000) (at least 1); burst is not used by them.
 */
export interface LimitSpec {
  ratePerS: number;
  burst: number;
  /** Window algorithms only; default 1000. */
  windowMs?: number;
}

export type DecisionSource = 'redis' | 'local' | 'lease' | 'failopen' | 'failclosed';

export interface Decision {
  allowed: boolean;
  /** Whole units still available right after this decision. */
  remaining: number;
  /** 0 when allowed; ms until this same request would be allowed; -1 = never (cost above burst / limit: 413, not 429). */
  retryAfterMs: number;
  /** Token bucket: burst; window algorithms: the per-window limit. */
  limit: number;
  /** Token bucket: ms until full; fixed / sliding window: until the current window ends; sliding log: until the oldest entry leaves. */
  resetMs: number;
  source: DecisionSource;
}

export interface RateLimiter {
  readonly algorithm: LimiterKind;
  /** Spend `cost` (default 1) units of `key` (the tenant). Throws on a bad spec / cost or a Redis error. */
  consume(key: string, spec: LimitSpec, cost?: number): Promise<Decision>;
  close(): Promise<void>;
}

/** Injectable clock (ms). */
export interface Clock {
  now(): number;
}
