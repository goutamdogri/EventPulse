// The L2 level: what CacheAside needs from Redis, as five operations. redisL2() implements them on an ioredis client
// (redis-cache, allkeys-lru), MemoryL2 in memory for tests.
//
// Version-guarded populate (the lost-update race):
//   reader R loads version 4 ............................................ R populates  <- must NOT win
//   writer commits version 5, invalidation: DEL key, ver:key = 5
// populate writes only if loaded.version >= ver:key, in one script, so R's late write of version 4 is refused.
// ver:key lives 2 x ttl (longer than any entry it guards). redis-cache may evict it (allkeys-lru); that only reopens
// the race for that key, bounded by the entry TTL.
//
// Stage 6 (step 5a): routedL2() is the same five operations on a Redis RING (packages/redis-ring). An entry, its
// version guard and its lease share a routing key (cfg:acme, ver:cfg:acme, lock:cfg:acme -> cfg:acme), so they are
// always on one node. During a reshard window:
//   get         miss on the new owner -> read the previous owner (dual-read / drain): entry, TTL and version floor;
//               the entry is adopted on the new owner only if its version >= the floor (else: stale, not served)
//   populate    the previous owner's floor still applies (an invalidation from before the change lives there)
//   invalidate  on EVERY owner of the window (current + previous), whatever the strategy: no dual read, and no
//               membership rolled back, can bring the deleted entry back
import type { Redis } from 'ioredis';
import { asRouter, defineScripts, routingKeyOf, scriptOn, SingleRedis } from '@eventpulse/redis';
import type { RedisRouter } from '@eventpulse/redis';
import type { CacheMetrics } from './metrics.js';
import type { Clock } from './options.js';
import { systemClock } from './options.js';

export interface L2Store {
  get(key: string): Promise<string | null>;
  /** SET key payload PX ttlMs unless version < ver:key. true = written. */
  populate(key: string, verKey: string, payload: string, version: number, ttlMs: number): Promise<boolean>;
  /** DEL key; ver:key = max(ver:key, minVersion) when minVersion is given. */
  invalidate(key: string, verKey: string, minVersion: number | null, verTtlMs: number): Promise<void>;
  /** SET lockKey owner NX PX ttlMs. true = this owner holds the lease. */
  acquireLease(lockKey: string, owner: string, ttlMs: number): Promise<boolean>;
  /** DEL lockKey if this owner still holds it. */
  releaseLease(lockKey: string, owner: string): Promise<void>;
  /** The version guard (debug). */
  getVersion(verKey: string): Promise<number | null>;
}

const SCRIPTS = {
  cachePopulate: {
    numberOfKeys: 2,
    lua: `local mv = redis.call('GET', KEYS[2])
if mv and tonumber(ARGV[2]) < tonumber(mv) then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[3])
return 1`,
  },
  cacheInvalidate: {
    numberOfKeys: 2,
    lua: `redis.call('DEL', KEYS[1])
if ARGV[1] ~= '' then
  local cur = redis.call('GET', KEYS[2])
  if not cur or tonumber(cur) < tonumber(ARGV[1]) then redis.call('SET', KEYS[2], ARGV[1], 'PX', ARGV[2]) end
end
return 1`,
  },
  cacheRelease: {
    numberOfKeys: 1,
    lua: `if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0`,
  },
  // populate with an extra floor (the previous owner's ver:key during a reshard): ver:key = max(ver:key, floor), then
  // the usual guard. ARGV: payload, version, ttlMs, floor ('' = none), floor ttlMs
  cacheAdopt: {
    numberOfKeys: 2,
    lua: `if ARGV[4] ~= '' then
  local cur = redis.call('GET', KEYS[2])
  if not cur or tonumber(cur) < tonumber(ARGV[4]) then redis.call('SET', KEYS[2], ARGV[4], 'PX', ARGV[5]) end
end
local mv = redis.call('GET', KEYS[2])
if mv and tonumber(ARGV[2]) < tonumber(mv) then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[3])
return 1`,
  },
};

/** The version of a CacheAside L2 payload (its JSON envelope's `ver`); NaN when it has none. */
export const envelopeVersion = (payload: string): number => {
  try {
    return Number((JSON.parse(payload) as { ver?: number }).ver);
  } catch {
    return Number.NaN;
  }
};

export interface RoutedL2Options {
  metrics?: CacheMetrics;
  /** The version of a payload, to check it against the floor before adopting it (default: the envelope's ver). */
  versionOf?: (payload: string) => number;
}

/** L2 over a RedisRouter: a ring (Stage 6), or one client (exactly redisL2). */
export function routedL2(target: Redis | RedisRouter, o: RoutedL2Options = {}): L2Store {
  const router = asRouter(target);
  if (router instanceof SingleRedis) return redisL2(router.client);
  const versionOf = o.versionOf ?? envelopeVersion;
  const fallback = (r: 'hit' | 'miss' | 'stale' | 'error') => o.metrics?.reshardFallback.labels(r).inc();
  const script = (c: Redis, name: keyof typeof SCRIPTS) => scriptOn(c, name, SCRIPTS[name]);
  /** The previous owner's floor for verKey ('' = none or unreachable). */
  const prevFloor = async (prev: { client: Redis } | null, verKey: string): Promise<{ floor: string; ttl: number }> => {
    if (!prev) return { floor: '', ttl: 0 };
    try {
      const res = (await prev.client.pipeline().get(verKey).pttl(verKey).exec()) ?? [];
      const v = res[0]?.[1] as string | null;
      return v === null || v === undefined ? { floor: '', ttl: 0 } : { floor: v, ttl: Math.max(1, Number(res[1]?.[1])) };
    } catch {
      return { floor: '', ttl: 0 };
    }
  };
  return {
    get: async (key) => {
      const rk = routingKeyOf(key);
      const v = await router.clientFor(rk).get(key);
      if (v !== null) return v;
      const prev = router.previousFor(rk);
      if (!prev) return null;
      const verKey = `ver:${key}`;
      let old: string | null;
      let ttl: number;
      let floor: { floor: string; ttl: number };
      try {
        const res = (await prev.client.pipeline().get(key).pttl(key).get(verKey).pttl(verKey).exec()) ?? [];
        old = (res[0]?.[1] as string | null) ?? null;
        ttl = Number(res[1]?.[1]);
        const f = (res[2]?.[1] as string | null) ?? null;
        floor = f === null ? { floor: '', ttl: 0 } : { floor: f, ttl: Math.max(1, Number(res[3]?.[1])) };
      } catch {
        fallback('error');
        return null;
      }
      if (old === null || !(ttl > 0)) return (fallback('miss'), null);
      const ver = versionOf(old);
      if (!Number.isFinite(ver)) return (fallback('miss'), null);
      const ok = (await script(router.clientFor(rk), 'cacheAdopt')([key, verKey], [old, ver, ttl, floor.floor, floor.ttl || ttl])) === 1;
      fallback(ok ? 'hit' : 'stale');
      return ok ? old : null;
    },
    populate: async (key, verKey, payload, version, ttlMs) => {
      const rk = routingKeyOf(key);
      const f = await prevFloor(router.previousFor(rk), verKey);
      return (await script(router.clientFor(rk), 'cacheAdopt')([key, verKey], [payload, version, ttlMs, f.floor, f.ttl || 2 * ttlMs])) === 1;
    },
    invalidate: async (key, verKey, minVersion, verTtlMs) => {
      const owners = router.ownersFor(routingKeyOf(key));
      const args = [minVersion === null ? '' : minVersion, verTtlMs];
      const [cur, ...rest] = owners.map((w) => script(w.client, 'cacheInvalidate')([key, verKey], args));
      // the previous owner may be gone (removed node): its failure must not fail the invalidation of the live one
      await Promise.all([cur, ...rest.map((p) => p.catch(() => undefined))]);
    },
    acquireLease: async (lockKey, owner, ttlMs) => (await router.clientFor(routingKeyOf(lockKey)).set(lockKey, owner, 'PX', ttlMs, 'NX')) === 'OK',
    releaseLease: async (lockKey, owner) => {
      await script(router.clientFor(routingKeyOf(lockKey)), 'cacheRelease')([lockKey], [owner]);
    },
    getVersion: async (verKey) => {
      const v = await router.clientFor(routingKeyOf(verKey)).get(verKey);
      return v === null ? null : Number(v);
    },
  };
}

export function redisL2(client: Redis): L2Store {
  const s = defineScripts(client, SCRIPTS);
  return {
    get: (key) => client.get(key),
    populate: async (key, verKey, payload, version, ttlMs) => (await s.cachePopulate([key, verKey], [payload, version, ttlMs])) === 1,
    invalidate: async (key, verKey, minVersion, verTtlMs) => {
      await s.cacheInvalidate([key, verKey], [minVersion === null ? '' : minVersion, verTtlMs]);
    },
    acquireLease: async (lockKey, owner, ttlMs) => (await client.set(lockKey, owner, 'PX', ttlMs, 'NX')) === 'OK',
    releaseLease: async (lockKey, owner) => {
      await s.cacheRelease([lockKey], [owner]);
    },
    getVersion: async (verKey) => {
      const v = await client.get(verKey);
      return v === null ? null : Number(v);
    },
  };
}

/** In-memory L2 with the same semantics (tests, and nodes sharing one process in tests). `down = true` fails every call. */
export class MemoryL2 implements L2Store {
  readonly data = new Map<string, { v: string; exp: number }>();
  down = false;
  /** Artificial latency of every call (ms, real timers). */
  delayMs = 0;
  calls = 0;

  constructor(private readonly clock: Clock = systemClock) {}

  private async op<R>(fn: () => R): Promise<R> {
    this.calls++;
    if (this.delayMs > 0) await new Promise((r) => setTimeout(r, this.delayMs));
    if (this.down) throw new Error('connect ECONNREFUSED (MemoryL2 down)');
    return fn();
  }
  private read(key: string): string | null {
    const e = this.data.get(key);
    if (!e) return null;
    if (e.exp <= this.clock.now()) {
      this.data.delete(key);
      return null;
    }
    return e.v;
  }
  private write(key: string, v: string, ttlMs: number) {
    this.data.set(key, { v, exp: this.clock.now() + ttlMs });
  }

  get(key: string) {
    return this.op(() => this.read(key));
  }
  populate(key: string, verKey: string, payload: string, version: number, ttlMs: number) {
    return this.op(() => {
      const mv = this.read(verKey);
      if (mv !== null && version < Number(mv)) return false;
      this.write(key, payload, ttlMs);
      return true;
    });
  }
  invalidate(key: string, verKey: string, minVersion: number | null, verTtlMs: number) {
    return this.op(() => {
      this.data.delete(key);
      if (minVersion === null) return;
      const cur = this.read(verKey);
      if (cur === null || Number(cur) < minVersion) this.write(verKey, String(minVersion), verTtlMs);
    });
  }
  acquireLease(lockKey: string, owner: string, ttlMs: number) {
    return this.op(() => {
      if (this.read(lockKey) !== null) return false;
      this.write(lockKey, owner, ttlMs);
      return true;
    });
  }
  releaseLease(lockKey: string, owner: string) {
    return this.op(() => {
      if (this.read(lockKey) === owner) this.data.delete(lockKey);
    });
  }
  getVersion(verKey: string) {
    return this.op(() => {
      const v = this.read(verKey);
      return v === null ? null : Number(v);
    });
  }
}
