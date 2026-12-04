// Cache-aside with two levels (S5-F5, step 2a).
//
//   get(key)
//     L1 fresh                          -> value (maybe start a background refresh: XFetch)
//     L2 hit (redis-cache)              -> fill L1 with min(L1 TTL, the entry's remaining L2 TTL) -> value
//     miss                              -> single-flight (one load per key per process)
//                                           [cross-node lease: the winner loads, others poll L2, then load anyway]
//                                           origin slot (originConcurrency, queue timeout -> CacheOverloadError)
//                                           load(key) with originTimeoutMs -> CacheOriginError on failure / timeout
//                                           populate L1 + L2, unless an invalidation newer than the load happened
//     origin failed or overloaded       -> an expired L1 entry younger than staleMaxAgeMs is served (stale-while-
//                                           error) and a background retry is scheduled; otherwise the error
//
//   invalidate(key, minVersion?)        -> L1 delete, L2 DEL + ver:key = minVersion; loads in flight that read an
//                                           older version are not cached (version guard, both levels)
//
// Entries are envelopes { v, ver, exp, neg, d } (value, its version, absolute expiry, negative flag, last load ms),
// the same in L1 and L2. "Does not exist" (load -> null) is cached as a negative entry with negativeTtlMs. L1 is a
// bounded LRU, so a flood of random keys cannot grow memory. L2 errors are misses / skipped writes, never failures:
// correctness never depends on Redis.
import { classifyRedisError } from '@eventpulse/redis';
import { CacheOriginError, CacheOverloadError } from './errors.js';
import type { L2Store } from './l2.js';
import { Lru } from './lru.js';
import type { CacheMetrics } from './metrics.js';
import { jittered, systemClock } from './options.js';
import type { CacheAsideOptions, Loaded } from './options.js';

/** Stored form (L1 and L2). exp: epoch ms. d: duration of the load that produced it (ms; XFetch delta). */
export interface Envelope {
  v: unknown;
  ver: number;
  exp: number;
  neg: 0 | 1;
  d: number;
}

export interface L1Entry<T> {
  v: T | null;
  ver: number;
  exp: number;
  neg: boolean;
  d: number;
}

/** Per-key invalidation state for the L1 guard: highest version announced, count of unversioned invalidations. */
interface Guard {
  minVer: number;
  unversioned: number;
}
interface GuardSnapshot {
  unversioned: number;
  epoch: number;
}

export interface CacheStats {
  name: string;
  l1Entries: number;
  inflight: number;
  originActive: number;
  originQueued: number;
  /** Highest number of concurrent origin loads seen (tests: never above originConcurrency). */
  originMaxActive: number;
  counters: Record<string, number>;
}

export interface CacheDeps {
  l2?: L2Store;
  metrics?: CacheMetrics;
}

export class CacheAside<T> {
  readonly name: string;
  private readonly o: CacheAsideOptions<T>;
  private readonly clock;
  private readonly random;
  private readonly nodeId: string;
  private readonly l1: Lru<string, L1Entry<T>> | null;
  private readonly guards: Lru<string, Guard>;
  private epoch = 0;
  private readonly inflight = new Map<string, Promise<{ v: T | null }>>();
  private readonly refreshing = new Set<string>();
  private readonly retrying = new Map<string, NodeJS.Timeout>();
  private active = 0;
  private maxActive = 0;
  private readonly queue: { resolve(): void; reject(e: Error): void; timer: NodeJS.Timeout }[] = [];
  private readonly counters: Record<string, number> = {};
  private readonly l2?: L2Store;
  private readonly m?: CacheMetrics;

  constructor(opts: CacheAsideOptions<T>, deps: CacheDeps = {}) {
    if (!/^[a-z][a-z0-9_-]{0,31}$/.test(opts.name)) throw new Error(`cache name must be [a-z][a-z0-9_-]{0,31}, got "${opts.name}"`);
    if (opts.originConcurrency < 1) throw new RangeError('originConcurrency must be >= 1');
    jittered(1, opts.jitter); // validates the jitter
    this.o = opts;
    this.name = opts.name;
    this.clock = opts.clock ?? systemClock;
    this.random = opts.random ?? Math.random;
    this.nodeId = opts.nodeId ?? `${process.pid}-${Math.random().toString(36).slice(2, 10)}`;
    this.l1 = opts.l1 ? new Lru(opts.l1.maxEntries) : null;
    this.guards = new Lru(Math.max(opts.l1 ? opts.l1.maxEntries : 0, 10_000));
    this.l2 = deps.l2;
    this.m = deps.metrics;
    this.m?.l1Entries.labels(this.name).set(0);
  }

  // ---- read path -------------------------------------------------------------------------------------------------

  async get(key: string): Promise<T | null> {
    const now = this.clock.now();
    let stale: L1Entry<T> | undefined;
    if (this.l1) {
      const e = this.l1.get(key);
      if (e && e.exp > now) {
        this.count('l1', e.neg ? 'negative' : 'hit');
        this.maybeRefresh(key, e, now);
        return e.v;
      }
      if (e) {
        if (now - e.exp <= this.o.staleMaxAgeMs) stale = e;
        else this.l1.delete(key);
      }
      this.count('l1', 'miss');
    }

    if (this.l2) {
      const snap = this.snapshot(key);
      const env = await this.l2Get(key);
      if (env && env.exp > this.clock.now()) {
        this.count('l2', env.neg ? 'negative' : 'hit');
        const e = this.fromEnvelope(env);
        this.fillL1(key, e, snap);
        this.maybeRefresh(key, e, this.clock.now());
        return e.v;
      }
      this.count('l2', 'miss');
    }

    try {
      return (await this.flight(key)).v;
    } catch (err) {
      if (stale && (err instanceof CacheOriginError || err instanceof CacheOverloadError) && this.clock.now() - stale.exp <= this.o.staleMaxAgeMs) {
        this.count('l1', 'stale');
        this.inc('stale_served');
        this.m?.staleServed.labels(this.name).inc();
        this.scheduleRetry(key);
        return stale.v;
      }
      throw err;
    }
  }

  // ---- invalidation ----------------------------------------------------------------------------------------------

  /**
   * Drop the key from L1 and L2. With minVersion, no load of an older version can be cached afterwards (on this node
   * via the L1 guard, on every node via ver:key in L2). Without it, loads in flight on THIS node are not cached.
   */
  async invalidate(key: string, minVersion?: number | null, source: 'event' | 'manual' = 'event'): Promise<void> {
    this.l1?.delete(key);
    this.inflight.delete(key); // later get()s start a fresh load instead of joining one that may read old data
    const g = this.guards.get(key) ?? { minVer: 0, unversioned: 0 };
    if (minVersion !== undefined && minVersion !== null) g.minVer = Math.max(g.minVer, minVersion);
    else g.unversioned++;
    this.guards.set(key, g);
    this.inc(`invalidations_${source}`);
    this.m?.invalidations.labels(this.name, source).inc();
    this.gaugeL1();
    if (!this.l2) return;
    try {
      await this.l2.invalidate(this.rk(key), this.vk(key), minVersion ?? null, 2 * this.o.ttlMs);
    } catch (e) {
      this.l2Error('invalidate', e);
    }
  }

  /** Drop every L1 entry (the invalidation stream had a gap). Loads in flight are not cached in L1. L2 is untouched. */
  clearL1(): void {
    this.l1?.clear();
    this.epoch++;
    this.inflight.clear();
    this.inc('invalidations_flush');
    this.m?.invalidations.labels(this.name, 'flush').inc();
    this.gaugeL1();
  }

  // ---- debug ----------------------------------------------------------------------------------------------------

  async peek(key: string): Promise<{ key: string; l1: L1Entry<T> | null; l2: Envelope | null | 'error'; l2Version: number | null | 'error'; minVersion: number }> {
    let l2: Envelope | null | 'error' = null;
    let l2Version: number | null | 'error' = null;
    if (this.l2) {
      try {
        const raw = await this.l2.get(this.rk(key));
        l2 = raw ? (JSON.parse(raw) as Envelope) : null;
        l2Version = await this.l2.getVersion(this.vk(key));
      } catch {
        l2 = 'error';
        l2Version = 'error';
      }
    }
    return { key, l1: this.l1?.peek(key) ?? null, l2, l2Version, minVersion: this.guards.peek(key)?.minVer ?? 0 };
  }

  stats(): CacheStats {
    return {
      name: this.name,
      l1Entries: this.l1?.size ?? 0,
      inflight: this.inflight.size,
      originActive: this.active,
      originQueued: this.queue.length,
      originMaxActive: this.maxActive,
      counters: { ...this.counters },
    };
  }

  /** Cancel background retries (shutdown, tests). */
  close(): void {
    for (const t of this.retrying.values()) clearTimeout(t);
    this.retrying.clear();
  }

  // ---- loading -----------------------------------------------------------------------------------------------------

  private flight(key: string): Promise<{ v: T | null }> {
    if (this.o.singleFlight) {
      const p = this.inflight.get(key);
      if (p) {
        this.inc('coalesced');
        this.m?.coalesced.labels(this.name).inc();
        return p;
      }
    }
    const p = this.loadAndPopulate(key);
    if (this.o.singleFlight) {
      this.inflight.set(key, p);
      const done = () => {
        if (this.inflight.get(key) === p) this.inflight.delete(key);
      };
      p.then(done, done);
    }
    return p;
  }

  private async loadAndPopulate(key: string): Promise<{ v: T | null }> {
    const snap = this.snapshot(key);
    const lease = this.o.crossNodeLease;
    let holding = false;
    if (lease && this.l2) {
      let leaseError = false;
      try {
        holding = await this.l2.acquireLease(this.lk(key), this.nodeId, lease.ttlMs);
      } catch (e) {
        leaseError = true;
        this.l2Error('lease', e);
        this.leaseOutcome('error');
      }
      if (holding) this.leaseOutcome('acquired');
      else if (!leaseError) {
        const filled = await this.waitForFill(key, lease.waitMs, lease.pollMs ?? 20);
        if (filled) {
          this.leaseOutcome('filled');
          const e = this.fromEnvelope(filled);
          this.fillL1(key, e, snap);
          return { v: e.v };
        }
        this.leaseOutcome('timeout');
      }
    }
    try {
      const { loaded, d } = await this.loadOrigin(key);
      return { v: await this.populate(key, loaded, d, snap) };
    } finally {
      if (holding) {
        this.l2!.releaseLease(this.lk(key), this.nodeId).catch((e: unknown) => this.l2Error('lease', e));
      }
    }
  }

  private async waitForFill(key: string, waitMs: number, pollMs: number): Promise<Envelope | null> {
    const deadline = Date.now() + waitMs;
    while (Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, Math.min(pollMs, Math.max(1, deadline - Date.now()))));
      const env = await this.l2Get(key);
      if (env && env.exp > this.clock.now()) return env;
    }
    return null;
  }

  /** One origin load: a slot, the timeout, metrics. The slot is held until the load really settles. */
  private async loadOrigin(key: string): Promise<{ loaded: Loaded<T> | null; d: number }> {
    try {
      await this.acquireSlot();
    } catch (e) {
      this.originOutcome('overload');
      throw e;
    }
    const t0 = performance.now();
    const c0 = this.clock.now();
    const minVersion = this.guards.peek(key)?.minVer ?? 0; // S6-F2: the loader may read a lagging replica
    const load = Promise.resolve().then(() => this.o.load(key, { minVersion }));
    const settled = load.finally(() => this.releaseSlot());
    settled.catch(() => undefined);
    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<never>((_, rej) => {
      timer = setTimeout(() => rej(new CacheOriginError(this.name, key, `origin load timed out after ${this.o.originTimeoutMs} ms`, true)), this.o.originTimeoutMs);
    });
    try {
      const loaded = await Promise.race([settled, timeout]);
      this.m?.originLoadSeconds.labels(this.name).observe((performance.now() - t0) / 1000);
      this.originOutcome(loaded === null || loaded.value === null ? 'not_found' : 'found');
      return { loaded, d: Math.max(0, this.clock.now() - c0) };
    } catch (e) {
      if (e instanceof CacheOriginError) {
        this.originOutcome('timeout');
        throw e;
      }
      this.originOutcome('error');
      throw new CacheOriginError(this.name, key, `origin load failed: ${e instanceof Error ? e.message : String(e)}`, false, e);
    } finally {
      clearTimeout(timer);
    }
  }

  /** Cache what was loaded unless an invalidation it does not include happened meanwhile. Returns the value. */
  private async populate(key: string, loaded: Loaded<T> | null, d: number, snap: GuardSnapshot): Promise<T | null> {
    const now = this.clock.now();
    const value = loaded?.value ?? null;
    const neg = value === null;
    const ver = loaded?.version ?? 0;
    const l2Ttl = jittered(neg ? this.o.negativeTtlMs : this.o.ttlMs, this.o.jitter, this.random);
    const entry: L1Entry<T> = { v: value, ver, exp: now + l2Ttl, neg, d };
    if (!this.accepts(key, ver, snap)) {
      this.rejected('l1');
      if (this.l2) this.rejected('l2');
      return value;
    }
    this.fillL1(key, entry, snap, now);
    if (this.l2) {
      this.m?.ttlSeconds.labels(this.name, 'l2', neg ? 'negative' : 'positive').observe(l2Ttl / 1000);
      const env: Envelope = { v: neg ? null : this.encode(value as T), ver, exp: entry.exp, neg: neg ? 1 : 0, d };
      try {
        if (!(await this.l2.populate(this.rk(key), this.vk(key), JSON.stringify(env), ver, l2Ttl))) this.rejected('l2');
      } catch (e) {
        this.l2Error('populate', e);
      }
    }
    return value;
  }

  /** L1 gets min(its own jittered TTL, the entry's remaining TTL), if the guard accepts the entry's version. */
  private fillL1(key: string, e: L1Entry<T>, snap: GuardSnapshot, now = this.clock.now()) {
    if (!this.l1 || !this.o.l1) return;
    if (!this.accepts(key, e.ver, snap)) {
      this.rejected('l1');
      return;
    }
    const own = jittered(e.neg ? Math.min(this.o.l1.ttlMs, this.o.negativeTtlMs) : this.o.l1.ttlMs, this.o.jitter, this.random);
    const exp = Math.min(now + own, e.exp);
    this.m?.ttlSeconds.labels(this.name, 'l1', e.neg ? 'negative' : 'positive').observe(Math.max(0, exp - now) / 1000);
    this.l1.set(key, { ...e, exp });
    this.gaugeL1();
  }

  /** XFetch: refresh before expiry with a probability that grows as expiry nears (and with the load duration). */
  private maybeRefresh(key: string, e: L1Entry<T>, now: number) {
    const ra = this.o.refreshAhead;
    if (!ra || e.d <= 0 || this.refreshing.has(key) || this.inflight.has(key)) return;
    if (now - e.d * ra.beta * Math.log(Math.max(this.random(), Number.MIN_VALUE)) < e.exp) return;
    this.refreshing.add(key);
    this.inc('refresh_ahead');
    this.flight(key).then(
      () => this.m?.refreshAhead.labels(this.name, 'ok').inc(),
      () => this.m?.refreshAhead.labels(this.name, 'error').inc(),
    ).finally(() => this.refreshing.delete(key));
  }

  private scheduleRetry(key: string) {
    if (this.retrying.has(key)) return;
    const t = setTimeout(() => {
      this.retrying.delete(key);
      this.flight(key).catch(() => undefined);
    }, this.o.staleRetryMs);
    t.unref?.();
    this.retrying.set(key, t);
  }

  // ---- origin concurrency --------------------------------------------------------------------------------------

  private acquireSlot(): Promise<void> {
    if (this.active < this.o.originConcurrency) {
      this.active++;
      this.maxActive = Math.max(this.maxActive, this.active);
      this.m?.originInflight.labels(this.name).set(this.active);
      return Promise.resolve();
    }
    return new Promise((resolve, reject) => {
      const w = {
        resolve,
        reject,
        timer: setTimeout(() => {
          const i = this.queue.indexOf(w);
          if (i >= 0) this.queue.splice(i, 1);
          this.m?.originQueueDepth.labels(this.name).set(this.queue.length);
          reject(new CacheOverloadError(this.name, `no origin slot within ${this.o.originQueueTimeoutMs} ms (${this.o.originConcurrency} loads running)`));
        }, this.o.originQueueTimeoutMs),
      };
      this.queue.push(w);
      this.m?.originQueueDepth.labels(this.name).set(this.queue.length);
    });
  }

  private releaseSlot() {
    const next = this.queue.shift();
    if (next) {
      clearTimeout(next.timer);
      this.m?.originQueueDepth.labels(this.name).set(this.queue.length);
      next.resolve(); // the slot passes to the waiter: active stays
    } else {
      this.active--;
      this.m?.originInflight.labels(this.name).set(this.active);
    }
  }

  // ---- helpers -----------------------------------------------------------------------------------------------------

  private snapshot(key: string): GuardSnapshot {
    return { unversioned: this.guards.peek(key)?.unversioned ?? 0, epoch: this.epoch };
  }

  private accepts(key: string, ver: number, snap: GuardSnapshot): boolean {
    const g = this.guards.peek(key);
    if (snap.epoch !== this.epoch) return false;
    if (!g) return true;
    return ver >= g.minVer && g.unversioned === snap.unversioned;
  }

  private async l2Get(key: string): Promise<Envelope | null> {
    if (!this.l2) return null;
    try {
      const raw = await this.l2.get(this.rk(key));
      if (raw === null) return null;
      const env = JSON.parse(raw) as Envelope;
      if (typeof env !== 'object' || env === null || typeof env.exp !== 'number' || typeof env.ver !== 'number') throw new Error('bad envelope');
      return env;
    } catch (e) {
      this.l2Error('get', e);
      return null;
    }
  }

  private fromEnvelope(env: Envelope): L1Entry<T> {
    return { v: env.neg ? null : this.decode(env.v), ver: env.ver, exp: env.exp, neg: env.neg === 1, d: env.d ?? 0 };
  }
  private encode(v: T): unknown {
    return this.o.codec ? this.o.codec.encode(v) : v;
  }
  private decode(x: unknown): T {
    return this.o.codec ? this.o.codec.decode(x) : (x as T);
  }

  private rk(key: string) {
    return `${this.name}:${key}`;
  }
  private vk(key: string) {
    return `ver:${this.name}:${key}`;
  }
  private lk(key: string) {
    return `lock:${this.name}:${key}`;
  }

  private inc(name: string, by = 1) {
    this.counters[name] = (this.counters[name] ?? 0) + by;
  }
  private count(level: 'l1' | 'l2', result: 'hit' | 'negative' | 'miss' | 'stale') {
    this.inc(`${level}_${result}`);
    this.m?.requests.labels(this.name, level, result).inc();
  }
  private originOutcome(o: 'found' | 'not_found' | 'error' | 'timeout' | 'overload') {
    this.inc(`origin_${o}`);
    this.m?.originLoads.labels(this.name, o).inc();
  }
  private leaseOutcome(o: 'acquired' | 'filled' | 'timeout' | 'error') {
    this.inc(`lease_${o}`);
    this.m?.leaseWaits.labels(this.name, o).inc();
  }
  private rejected(level: 'l1' | 'l2') {
    this.inc(`populate_rejected_${level}`);
    this.m?.populateRejectedStale.labels(this.name, level).inc();
  }
  private l2Error(op: string, e: unknown) {
    const kind = e instanceof SyntaxError || (e instanceof Error && e.message === 'bad envelope') ? 'other' : classifyRedisError(e);
    this.inc('l2_errors');
    this.m?.l2Errors.labels(this.name, op, kind).inc();
  }
  private gaugeL1() {
    this.m?.l1Entries.labels(this.name).set(this.l1?.size ?? 0);
  }
}
