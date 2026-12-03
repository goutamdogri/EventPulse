// LimitSpec -> the integer parameters both the Lua scripts and the in-memory twins use. One place, so the two can
// never disagree on rounding.
import type { Algorithm, LimitSpec } from './types.js';

/** Bounds keeping every intermediate value an exact integer in a double (< 2^53): burst x 10^6, rate x 1000 x ms. */
export const MAX_BURST = 100_000_000;
export const MAX_RATE_PER_S = 1_000_000;
export const MAX_WINDOW_MS = 86_400_000;
export const MAX_COST = 1_000_000;

export interface TokenParams {
  /** Tokens per second x 1000 = micro-tokens per ms. */
  rateMilli: number;
  burst: number;
}

export interface WindowParams {
  limit: number;
  windowMs: number;
}

export class LimitSpecError extends RangeError {
  constructor(message: string) {
    super(message);
    this.name = 'LimitSpecError';
  }
}

function int(name: string, v: number, min: number, max: number): number {
  if (!Number.isInteger(v) || v < min || v > max) throw new LimitSpecError(`${name} must be an integer in [${min}, ${max}], got ${v}`);
  return v;
}

export function tokenParams(s: LimitSpec): TokenParams {
  if (!(Number.isFinite(s.ratePerS) && s.ratePerS > 0 && s.ratePerS <= MAX_RATE_PER_S)) throw new LimitSpecError(`ratePerS must be in (0, ${MAX_RATE_PER_S}], got ${s.ratePerS}`);
  const rateMilli = Math.round(s.ratePerS * 1000);
  if (rateMilli < 1) throw new LimitSpecError(`ratePerS must be at least 0.001, got ${s.ratePerS}`);
  return { rateMilli, burst: int('burst', s.burst, 1, MAX_BURST) };
}

export function windowParams(s: LimitSpec): WindowParams {
  const { rateMilli } = tokenParams({ ratePerS: s.ratePerS, burst: 1 });
  const windowMs = int('windowMs', s.windowMs ?? 1000, 1, MAX_WINDOW_MS);
  return { windowMs, limit: Math.max(1, Math.floor((rateMilli * windowMs) / 1_000_000)) };
}

export function checkCost(cost: number): number {
  return int('cost', cost, 1, MAX_COST);
}

/** Redis key (prefix) of a tenant. The hash tag {tenant} keeps all of its keys on one cluster slot (Stage 6). */
export function limiterKey(algorithm: Algorithm, tenant: string): string {
  if (!tenant || /[{}]/.test(tenant)) throw new LimitSpecError(`bad limiter key "${tenant}"`);
  const tag = { token: 'tb', fixed: 'fw', sliding: 'sw', 'sliding-log': 'sl' }[algorithm];
  return `rl:${tag}:{${tenant}}`;
}
