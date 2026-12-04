// The in-memory twins of lua/*.lua: the same integer math, statement for statement, with an injectable clock.
// Used as the oracle the Lua results are compared against, for the property tests, and as the local fallback
// (step 6). Each function is one atomic check-and-update (JavaScript is single threaded).
import type { TokenParams, WindowParams } from '../params.js';
import { ExpiringMap } from './state.js';

/** { allowed, remaining, retryMs, resetMs }: what the scripts return. */
export type Raw = [allowed: 0 | 1, remaining: number, retryMs: number, resetMs: number];

const U = 1_000_000;

export class MemoryTokenBucket {
  readonly store: ExpiringMap<{ t: number; ts: number }>;
  constructor(maxKeys?: number) {
    this.store = new ExpiringMap(maxKeys);
  }

  step(key: string, p: TokenParams, cost: number, nowIn: number): Raw {
    let now = nowIn;
    const rate = p.rateMilli;
    const cap = p.burst * U;
    const fillMs = Math.ceil(cap / rate);
    const ttl = fillMs * 2;
    const s = this.store.get(key, now);
    let tokens = s ? s.t : cap;
    const ts = s ? s.ts : now;
    if (now < ts) now = ts;
    const elapsed = now - ts;
    tokens = elapsed >= fillMs ? cap : Math.min(cap, tokens + elapsed * rate);
    if (cost > p.burst) return [0, Math.floor(tokens / U), -1, Math.ceil((cap - tokens) / rate)];
    const need = cost * U;
    let allowed: 0 | 1 = 0;
    let retry = 0;
    if (tokens >= need) {
      tokens -= need;
      allowed = 1;
    } else {
      retry = Math.ceil((need - tokens) / rate);
    }
    this.store.set(key, { t: tokens, ts: now }, now + ttl, now);
    return [allowed, Math.floor(tokens / U), retry, Math.ceil((cap - tokens) / rate)];
  }

  /**
   * The twin of lease.lua: take min(want, whole tokens available) from the bucket. Returns { granted, remaining,
   * retryMs (until the rest of `need` is there; 0 when granted >= need), resetMs, refillMs (until the rest of
   * `want` is there; 0 when granted = want) }.
   */
  lease(key: string, p: TokenParams, want: number, need: number, nowIn: number): [granted: number, remaining: number, retryMs: number, resetMs: number, refillMs: number] {
    let now = nowIn;
    const rate = p.rateMilli;
    const cap = p.burst * U;
    const fillMs = Math.ceil(cap / rate);
    const s = this.store.get(key, now);
    let tokens = s ? s.t : cap;
    const ts = s ? s.ts : now;
    if (now < ts) now = ts;
    const elapsed = now - ts;
    tokens = elapsed >= fillMs ? cap : Math.min(cap, tokens + elapsed * rate);
    const granted = Math.min(want, Math.floor(tokens / U));
    tokens -= granted * U;
    const retry = granted < need ? Math.ceil(((need - granted) * U - tokens) / rate) : 0;
    const refill = granted < want ? Math.ceil(((want - granted) * U - tokens) / rate) : 0;
    this.store.set(key, { t: tokens, ts: now }, now + fillMs * 2, now);
    return [granted, Math.floor(tokens / U), retry, Math.ceil((cap - tokens) / rate), refill];
  }

  /** Current micro-token balance (tests). */
  peek(key: string, now: number) {
    return this.store.get(key, now);
  }
}

export class MemoryFixedWindow {
  readonly store: ExpiringMap<number>;
  constructor(maxKeys?: number) {
    this.store = new ExpiringMap(maxKeys);
  }

  step(prefix: string, p: WindowParams, cost: number, now: number): Raw {
    const { limit, windowMs: window } = p;
    const idx = Math.floor(now / window);
    const key = `${prefix}:${idx}`;
    const reset = (idx + 1) * window - now;
    let count = this.store.get(key, now) ?? 0;
    if (cost > limit) return [0, Math.max(0, limit - count), -1, reset];
    if (count + cost > limit) return [0, Math.max(0, limit - count), reset, reset];
    const first = count === 0;
    count += cost;
    this.store.set(key, count, first ? now + window * 2 : undefined, now); // PEXPIRE on the first hit only
    return [1, limit - count, 0, reset];
  }
}

export class MemorySlidingWindow {
  readonly store: ExpiringMap<number>;
  constructor(maxKeys?: number) {
    this.store = new ExpiringMap(maxKeys);
  }

  step(prefix: string, p: WindowParams, cost: number, now: number): Raw {
    const { limit, windowMs: window } = p;
    const idx = Math.floor(now / window);
    const elapsed = now - idx * window;
    const curKey = `${prefix}:${idx}`;
    let cur = this.store.get(curKey, now) ?? 0;
    const prev = this.store.get(`${prefix}:${idx - 1}`, now) ?? 0;
    const used = prev * (window - elapsed) + cur * window;
    const reset = window - elapsed;
    const remaining = (u: number) => Math.max(0, Math.floor((limit * window - u) / window));
    if (cost > limit) return [0, remaining(used), -1, reset];
    if (used + cost * window <= limit * window) {
      cur += cost;
      this.store.set(curKey, cur, now + window * 2, now);
      return [1, remaining(used + cost * window), 0, reset];
    }
    const r = (limit - cur - cost) * window;
    let retry = -1;
    if (r >= 0 && prev > 0) {
      const d = window - elapsed - Math.floor(r / prev);
      if (d < window - elapsed) retry = d;
    }
    if (retry < 0) {
      const r2 = (limit - cost) * window;
      let e = 0;
      if (cur * window > r2) e = window - Math.floor(r2 / cur);
      retry = window - elapsed + e;
    }
    return [0, remaining(used), retry, reset];
  }
}

export class MemorySlidingLog {
  /** Sorted admission times (one per admitted unit). */
  readonly store: ExpiringMap<number[]>;
  constructor(maxKeys?: number) {
    this.store = new ExpiringMap(maxKeys);
  }

  step(key: string, p: WindowParams, cost: number, now: number): Raw {
    const { limit, windowMs: window } = p;
    const log = (this.store.get(key, now) ?? []).filter((s) => s > now - window);
    const count = log.length;
    const resetMs = () => (log.length ? log[0] + window - now : 0);
    if (cost > limit) return [0, Math.max(0, limit - count), -1, resetMs()];
    if (count + cost > limit) {
      const i = count + cost - limit - 1;
      return [0, Math.max(0, limit - count), log[i] + window - now, resetMs()];
    }
    for (let k = 0; k < cost; k++) log.push(now);
    log.sort((a, b) => a - b); // a sorted set orders by score
    this.store.set(key, log, now + window * 2, now);
    return [1, limit - count - cost, 0, resetMs()];
  }
}
