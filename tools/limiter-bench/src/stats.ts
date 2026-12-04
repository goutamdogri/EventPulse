// Percentiles, the exact oracles and accuracy over what was actually sent.
import { MemoryLimiter } from '@eventpulse/ratelimit';
import type { LimitSpec } from '@eventpulse/ratelimit';

export function percentile(sorted: readonly number[], p: number): number {
  if (sorted.length === 0) return 0;
  return sorted[Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1))];
}

export interface Sent {
  tenant: number;
  /** When it was sent (ms since the run's start, client clock). */
  at: number;
  allowed: boolean;
}

/** Replay the same send times through an exact in-memory limiter: what an ideal limiter would have admitted. */
export function idealAdmitted(sent: readonly Sent[], algorithm: 'sliding-log' | 'token', spec: LimitSpec): number {
  const clock = { t: 0 };
  const lim = new MemoryLimiter(algorithm, { clock: { now: () => clock.t } });
  let n = 0;
  for (const s of [...sent].sort((a, b) => a.at - b.at)) {
    clock.t = 1_000_000 + Math.floor(s.at);
    if (lim.consumeSync(`t${s.tenant}`, spec).allowed) n++;
  }
  return n;
}

/** The most admitted by one tenant inside any window of `windowMs` (two pointers over its sorted admissions). */
export function maxInWindow(sent: readonly Sent[], windowMs = 1_000): number {
  const byTenant = new Map<number, number[]>();
  for (const s of sent) if (s.allowed) (byTenant.get(s.tenant) ?? byTenant.set(s.tenant, []).get(s.tenant)!).push(s.at);
  let max = 0;
  for (const ts of byTenant.values()) {
    ts.sort((a, b) => a - b);
    let i = 0;
    for (let j = 0; j < ts.length; j++) {
      while (ts[j] - ts[i] >= windowMs) i++;
      max = Math.max(max, j - i + 1);
    }
  }
  return max;
}

export interface Accuracy {
  admitted: number;
  /** An exact sliding log (limit = rate per 1 s): the strict reference. */
  idealSlidingLog: number;
  /** An exact token bucket (rate, burst): the reference for token and lease. */
  idealTokenBucket: number;
  errorVsSlidingLog: number;
  errorVsTokenBucket: number;
  /** Max admitted by one tenant in any 1 s, minus its rate (over-admission beyond the sustained rate). */
  maxIn1s: number;
  maxOverAdmission1s: number;
}

export function accuracy(sent: readonly Sent[], spec: LimitSpec): Accuracy {
  const admitted = sent.filter((s) => s.allowed).length;
  const idealSlidingLog = idealAdmitted(sent, 'sliding-log', { ratePerS: spec.ratePerS, burst: 1, windowMs: 1_000 });
  const idealTokenBucket = idealAdmitted(sent, 'token', spec);
  const maxIn1s = maxInWindow(sent);
  const rel = (a: number, b: number) => (b === 0 ? 0 : Number(((a - b) / b).toFixed(4)));
  return {
    admitted,
    idealSlidingLog,
    idealTokenBucket,
    errorVsSlidingLog: rel(admitted, idealSlidingLog),
    errorVsTokenBucket: rel(admitted, idealTokenBucket),
    maxIn1s,
    maxOverAdmission1s: maxIn1s - Math.floor(spec.ratePerS),
  };
}
