// The L2 level: what CacheAside needs from Redis, as five operations. redisL2() implements them on an ioredis client
// (redis-cache, allkeys-lru), MemoryL2 in memory for tests.
//
// Version-guarded populate (the lost-update race):
//   reader R loads version 4 ............................................ R populates  <- must NOT win
//   writer commits version 5, invalidation: DEL key, ver:key = 5
// populate writes only if loaded.version >= ver:key, in one script, so R's late write of version 4 is refused.
// ver:key lives 2 x ttl (longer than any entry it guards). redis-cache may evict it (allkeys-lru); that only reopens
// the race for that key, bounded by the entry TTL.
import type { Redis } from 'ioredis';
import { defineScripts } from '@eventpulse/redis';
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
};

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
