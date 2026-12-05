// Options of CacheAside, the CACHE_MODE presets (R6) and TTL jitter.

export interface Clock {
  now(): number;
}
export const systemClock: Clock = { now: () => Date.now() };

/**
 * What the origin returns: the value and its version. `null`, or `value: null`, = the key does not exist (negative
 * cached for negativeTtlMs). A negative answer WITH a version (a revoked API key: its tenant's version) passes the
 * version guard after the invalidation that caused it; a bare `null` has version 0.
 */
export interface Loaded<T> {
  value: T | null;
  version: number;
}

/**
 * What the cache knows when it calls load() (Stage 6, S6-F2). minVersion: the highest version announced for this key
 * by an invalidation on this node (0 = none). A loader reading a replica asks for at least this version (packages/pg
 * ReadRouter minVersion), so a lagging replica cannot hand back the very version the invalidation replaced.
 */
export interface LoadContext {
  minVersion: number;
}

export interface CacheAsideOptions<T> {
  /** Metric label and Redis key prefix: L2 keys are `<name>:<key>`, `ver:<name>:<key>`, `lock:<name>:<key>`. */
  name: string;
  /** In-process level. ttlMs is capped by the L2 entry's remaining TTL. false = no L1. */
  l1: { maxEntries: number; ttlMs: number } | false;
  /** Base TTL of a positive entry (L2, and L1 unless l1.ttlMs is shorter). */
  ttlMs: number;
  /** Uniform jitter: TTL x [1 - jitter, 1 + jitter], drawn independently for L1 and L2. 0 = none. */
  jitter: number;
  /** TTL of "does not exist" (negative) entries, jittered the same way. */
  negativeTtlMs: number;
  /** Serve an expired L1 entry up to this age past its expiry while the origin fails or is overloaded. 0 = never. */
  staleMaxAgeMs: number;
  /** Probabilistic early refresh (XFetch). beta 1 = the paper's default; larger refreshes earlier. */
  refreshAhead: { beta: number } | false;
  /** Coalesce concurrent misses of one key in this process into one origin load (R6 knob). */
  singleFlight: boolean;
  /** Coalesce across nodes: the lease winner loads, the others poll L2 for up to waitMs, then load themselves. */
  crossNodeLease: { ttlMs: number; waitMs: number; pollMs?: number } | false;
  /** Max concurrent origin loads of this cache in this process (protects the origin when L2 is down). */
  originConcurrency: number;
  /** Max time a load waits for an origin slot; beyond it: CacheOverloadError (callers answer 503). */
  originQueueTimeoutMs: number;
  /** Max time of one origin load; beyond it: CacheOriginError (the load itself keeps its slot until it settles). */
  originTimeoutMs: number;
  /** After serving stale, retry the origin in the background after this delay. */
  staleRetryMs: number;
  load(key: string, ctx: LoadContext): Promise<Loaded<T> | null>;
  /** Value <-> JSON-safe form stored in the envelope. Default: the value as is (JSON). */
  codec?: { encode(v: T): unknown; decode(x: unknown): T };
  /** Identifies this node's cross-node leases. */
  nodeId?: string;
  clock?: Clock;
  random?: () => number;
}

export const CACHE_MODES = ['naive', 'singleflight', 'full'] as const;
export type CacheMode = (typeof CACHE_MODES)[number];

export type CacheTuning = Pick<CacheAsideOptions<unknown>, 'jitter' | 'singleFlight' | 'refreshAhead' | 'crossNodeLease'>;

/**
 * CACHE_MODE (experiment R6):
 *   naive         no single-flight, no jitter, no early refresh, no lease: every miss goes to the origin
 *   singleflight  per-process single-flight + jitter
 *   full          + refresh-ahead (XFetch, beta 1) + cross-node lease
 */
export function cacheModePreset(mode: CacheMode, jitter = 0.2): CacheTuning {
  switch (mode) {
    case 'naive':
      return { jitter: 0, singleFlight: false, refreshAhead: false, crossNodeLease: false };
    case 'singleflight':
      return { jitter, singleFlight: true, refreshAhead: false, crossNodeLease: false };
    case 'full':
      return { jitter, singleFlight: true, refreshAhead: { beta: 1 }, crossNodeLease: { ttlMs: 2_000, waitMs: 500, pollMs: 20 } };
  }
}

export function parseCacheMode(s: string | undefined, dflt: CacheMode = 'full'): CacheMode {
  if (s === undefined || s === '') return dflt;
  if (!(CACHE_MODES as readonly string[]).includes(s)) throw new Error(`CACHE_MODE must be one of ${CACHE_MODES.join(', ')}, got "${s}"`);
  return s as CacheMode;
}

/** ttl x (1 - j + 2j x rand): uniform in [ttl(1-j), ttl(1+j)). At least 1 ms. */
export function jittered(ttlMs: number, jitter: number, random: () => number = Math.random): number {
  if (jitter < 0 || jitter >= 1) throw new RangeError(`jitter must be in [0, 1), got ${jitter}`);
  return Math.max(1, Math.round(ttlMs * (1 - jitter + 2 * jitter * random())));
}

/** Defaults for everything but name / load / ttl: the PRD values used by step 2b. */
export const CACHE_DEFAULTS = {
  jitter: 0.2,
  negativeTtlMs: 30_000,
  staleMaxAgeMs: 15 * 60_000,
  refreshAhead: { beta: 1 },
  singleFlight: true,
  crossNodeLease: false,
  originConcurrency: 16,
  originQueueTimeoutMs: 1_000,
  originTimeoutMs: 2_000,
  staleRetryMs: 1_000,
} as const satisfies Partial<CacheAsideOptions<unknown>>;
