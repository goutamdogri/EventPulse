// Everything an API node needs to read tenant config and API keys through the cache (S5-F5, step 2b), in one place
// so ingest-api, query-api (and later the notifier) wire it the same way:
//
//   Postgres pool (DATABASE_URL)   origin of both caches
//   redis-cache client (hot)       L2 (CACHE_L2=redis), shared by both caches; Stage 6 (step 5a): the CACHE RING
//                                  (redis-cache-1..2, REDIS_RINGS=on, the default) instead of the single redis-cache
//   cfg:{tenant}                   TenantConfig (packages/tenant-config)       when the service asks for it
//   key:{sha256}                   API key -> tenant (packages/tenant-auth)     when AUTH_SOURCE=postgres
//   KeyResolver                    the cache, then API_KEYS as a fallback (or API_KEYS only with AUTH_SOURCE=env)
//   ConfigInvalidator              config.changed -> invalidate (CFG_INVALIDATION=on and a cache exists)
//
// The invalidator starts in the background and retries: a node whose consumer is not running yet still serves, with
// the TTL as the staleness bound, and its first caught-up probe flushes L1.
import { createPool, createReplicaReads } from '@eventpulse/pg';
import type { ReadRoutingConfig, ReplicaReads } from '@eventpulse/pg';
import pg from 'pg';
import type { Registry } from '@prometheus-io/client';
import { CacheMetrics, routedL2 } from '@eventpulse/cache';
import type { CacheAside, CacheEnvConfig, CacheStats } from '@eventpulse/cache';
import type { KafkaClientConfig } from '@eventpulse/kafka-config';
import { ConfigChangedSerde } from '@eventpulse/outbox';
import { closeRedis, createRedis } from '@eventpulse/redis';
import type { Redis, RedisMetrics } from '@eventpulse/redis';
import { EventEmitter } from 'node:events';
import { directoryUrlFromEnv } from '@eventpulse/pg';
import { openRing } from '@eventpulse/redis-ring';
import type { RingFollower, RingsEnvConfig } from '@eventpulse/redis-ring';
import { ShardRouter, ShardedTenantDb, SingleTenantDb, apiKeyReads, openDirectory, tenantScopedReads } from '@eventpulse/shard-router';
import type { DirectoryStore, TenantDb } from '@eventpulse/shard-router';
import type { DirectoryKind } from '@eventpulse/outbox';
import { RegistryClient } from '@eventpulse/schema';
import { createApiKeyCache, resolverFor } from '@eventpulse/tenant-auth';
import type { ApiKeyCacheConfig, AuthSource, KeyResolver } from '@eventpulse/tenant-auth';
import { createTenantConfigCache, lostInvalidationBoundMs } from '@eventpulse/tenant-config';
import type { TenantConfig, TenantConfigCacheConfig } from '@eventpulse/tenant-config';
import type { InvalidatorEnvConfig } from './env.js';
import { ConfigInvalidator } from './invalidator.js';
import { InvalidationMetrics } from './metrics.js';

export interface TenantCachesOptions {
  service: string;
  databaseUrl?: string;
  /** S6-F2: the replica for tolerant loads (packages/pg readRoutingFromEnv); absent = every load on the primary. */
  readRouting?: ReadRoutingConfig;
  /** Connections of the cache's origin pool (CACHE_PG_POOL_MAX, default 4). */
  pgPoolMax?: number;
  authSource: AuthSource;
  apiKeys?: ReadonlyMap<string, string>;
  shared: CacheEnvConfig;
  /** The tenant config cache; false for services that only authenticate (query-api). */
  cfg: TenantConfigCacheConfig | false;
  keys: ApiKeyCacheConfig;
  invalidator: InvalidatorEnvConfig;
  kafka: KafkaClientConfig;
  schemaRegistry: { url: string; timeoutMs: number };
  registry: Registry;
  redisMetrics?: RedisMetrics;
  /** S6-F5: the Redis rings (ringsConfigFromEnv); enabled -> L2 on the "cache" ring. Absent or off: single redis-cache. */
  rings?: RingsEnvConfig;
  /**
   * S6-F5 (step 5b): pg-directory (ring memberships with RING_SOURCE=directory). Default: DIRECTORY_URL, or derived
   * from databaseUrl (packages/pg directoryUrlFromEnv).
   */
  directoryUrl?: string;
  /**
   * S6-F5 (step 5c): tenant data on the shards (default: on whenever a directory URL is known). The config snapshot
   * is read on the tenant's shard; an API key is looked up in api_key_index (directory) and read on its tenant's shard.
   * false = every tenant on the core database (Stage 5).
   */
  sharding?: boolean;
  /** SHARD_MAP_POLL_MS for the router (default 5000). */
  shardMapPollMs?: number;
  log?: (line: string) => void;
}

export class TenantCacheUnavailableError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'TenantCacheUnavailableError';
  }
}

export class TenantCaches {
  readonly pool?: pg.Pool;
  /** S6-F2: the cache origin's reads (replica when fresh, primary otherwise). */
  readonly reads?: ReplicaReads;
  readonly redis?: Redis;
  /** S6-F5: the cache ring (instead of `redis`) when REDIS_RINGS=on. */
  readonly ring?: RingFollower;
  /** S6-F5 (step 5b): the directory, read only (rings), shared with the limiter ring of the same process. */
  readonly directory?: DirectoryStore;
  /**
   * config.changed directory events, as the invalidation consumer sees them: 'ring' (ringId, epoch) and 'shard_map'
   * (epoch). The cache ring follows them itself; other followers of the process (the limiter ring) subscribe.
   */
  readonly directoryEvents = new EventEmitter();
  /** S6-F5 (step 5c): where tenant rows are read (the shards through the router, or the core database). */
  readonly tenantDb?: TenantDb;
  readonly shardRouter?: ShardRouter;
  readonly cfgCache?: CacheAside<TenantConfig>;
  readonly keyCache?: CacheAside<string>;
  readonly resolver: KeyResolver;
  readonly invalidator?: ConfigInvalidator;
  private stopped = false;
  private retryTimer?: NodeJS.Timeout;
  private startError?: string;

  constructor(private readonly o: TenantCachesOptions) {
    if (o.databaseUrl) {
      // S6-F3: the cache origin goes through PgBouncer like every other request path.
      this.pool = createPool({ url: o.databaseUrl, name: `${o.service}-cache`, max: o.pgPoolMax ?? 4, onIdleError: () => undefined });
    }
    const metrics = new CacheMetrics(o.registry);
    this.directory = this.openDirectoryFor(o);
    if (this.pool && o.shared.l2 === 'redis') {
      if (o.rings?.enabled) {
        this.ring = openRing({ ringId: 'cache', config: o.rings, base: o.shared.redis, profile: 'hot', clientName: 'cache', registry: o.registry, redisMetrics: o.redisMetrics, log: o.log, directory: this.directory });
      } else {
        this.redis = createRedis(o.shared.redis, { profile: 'hot', name: 'cache', metrics: o.redisMetrics });
        this.redis.on('error', () => undefined);
      }
    }
    const l2Target = this.ring?.ring ?? this.redis;
    const deps = { l2: l2Target ? routedL2(l2Target, { metrics }) : undefined, metrics };
    if (this.pool) {
      this.reads = createReplicaReads({
        service: `${o.service}-cache`,
        primary: this.pool,
        config: o.readRouting ?? { maxLagMs: 0, probeMs: 1_000 },
        registry: o.registry,
        poolMax: o.pgPoolMax ?? 4,
      });
    }
    if (this.pool && this.reads) {
      if (this.directory && o.sharding !== false) {
        this.shardRouter = new ShardRouter({
          directory: this.directory,
          service: `${o.service}-cache`,
          credentialsFrom: o.databaseUrl,
          pollMs: o.shardMapPollMs ?? 5_000,
          registry: o.registry,
          poolMax: o.pgPoolMax ?? 4,
          readRouting: o.readRouting ? { maxLagMs: o.readRouting.maxLagMs, probeMs: o.readRouting.probeMs } : undefined,
          log: o.log,
        });
        this.tenantDb = new ShardedTenantDb(this.shardRouter);
      } else {
        this.tenantDb = new SingleTenantDb(this.pool, this.reads.router);
      }
    }
    const keyIndex = this.shardRouter ? this.directory!.keys : null;
    if (this.tenantDb && o.cfg) this.cfgCache = createTenantConfigCache(tenantScopedReads(this.tenantDb), o.shared, o.cfg, deps);
    if (this.tenantDb && o.authSource === 'postgres') this.keyCache = createApiKeyCache(apiKeyReads(this.tenantDb, keyIndex), o.shared, o.keys, deps);
    this.resolver = resolverFor(o.authSource, { pool: this.pool, apiKeys: o.apiKeys, cache: this.keyCache });
    if (o.invalidator.enabled && (this.cfgCache || this.keyCache)) {
      this.invalidator = new ConfigInvalidator({
        kafka: o.kafka,
        topic: o.invalidator.topic,
        service: o.service,
        serde: new ConfigChangedSerde(new RegistryClient({ url: o.schemaRegistry.url, timeoutMs: o.schemaRegistry.timeoutMs })),
        targets: { cfg: this.cfgCache, key: this.keyCache },
        maxGapMs: o.invalidator.maxGapMs,
        probeIntervalMs: o.invalidator.probeIntervalMs,
        metrics: new InvalidationMetrics(o.registry),
        log: o.log,
        onDirectory: (kind, epoch, ringId) => this.onDirectory(kind, epoch, ringId),
      });
    }
  }

  /** The directory (shard map, key index, ring memberships), or undefined when no URL is known or derivable. */
  openDirectoryFor(o: TenantCachesOptions): DirectoryStore | undefined {
    if (this.directory) return this.directory;
    const wanted = (o.sharding !== false && !!o.databaseUrl) || (o.rings?.enabled && o.rings.source === 'directory');
    if (!wanted) return undefined;
    const url = o.directoryUrl ?? directoryUrlFromEnv({ ...process.env, DATABASE_URL: o.databaseUrl ?? process.env.DATABASE_URL });
    return url ? openDirectory({ url, name: o.service, max: 2 }) : undefined;
  }

  private onDirectory(kind: DirectoryKind, epoch: number | null, ringId: string | null): void {
    if (kind === 'ring' && (ringId === null || ringId === 'cache')) void this.ring?.poll(true);
    if (kind === 'shard_map') void this.shardRouter?.onEvent(epoch).catch(() => undefined);
    this.directoryEvents.emit(kind, ringId, epoch);
  }

  private routerStarted?: Promise<unknown>;

  /**
   * S6-F5 (step 5c): start, and wait (at most `timeoutMs`) for the first shard map, so the first request is routed.
   * A directory that is down at start does not block the service: after the timeout it serves (tenant reads answer
   * directory_unavailable until the router's poll loads the map).
   */
  async startAndRoute(timeoutMs = 5_000): Promise<void> {
    this.start();
    if (this.routerStarted) await Promise.race([this.routerStarted, new Promise((r) => setTimeout(r, timeoutMs).unref?.())]);
  }

  /** Start the invalidation consumer in the background; retried every 5 s until it runs. */
  start(): void {
    this.reads?.start(); // S6-F2: the replica lag probe (idempotent)
    this.routerStarted ??= this.shardRouter?.start(); // S6-F5: the shard map (retried by its poll while the directory is down)
    if (!this.invalidator || this.stopped) return;
    this.invalidator.start().then(
      () => {
        this.startError = undefined;
      },
      (e: unknown) => {
        this.startError = (e as Error).message;
        this.o.log?.(`[config-invalidator] start failed (${this.startError}); retrying in 5 s, TTL bounds staleness meanwhile`);
        void this.invalidator?.stop();
        this.retryTimer = setTimeout(() => this.start(), 5_000);
        this.retryTimer.unref?.();
      },
    );
  }

  async stop(): Promise<void> {
    this.stopped = true;
    clearTimeout(this.retryTimer);
    await this.invalidator?.stop();
    this.cfgCache?.close();
    this.keyCache?.close();
    if (this.redis) await closeRedis(this.redis).catch(() => undefined);
    this.ring?.stop();
    await this.ring?.ring.close();
    await this.directory?.o.pool.end().catch(() => undefined);
    await this.shardRouter?.stop();
    await this.reads?.stop();
    await this.pool?.end().catch(() => undefined);
  }

  /** The tenant's config (snapshot) or null for an unknown tenant. Throws CacheOriginError / CacheOverloadError. */
  async tenantConfig(tenantId: string): Promise<TenantConfig | null> {
    if (!this.cfgCache) throw new TenantCacheUnavailableError('tenant config cache not configured (needs DATABASE_URL)');
    return this.cfgCache.get(tenantId);
  }

  /** `cfg:acme`, `key:<sha256>`: what each level holds (debug). */
  async peek(key: string): Promise<unknown> {
    const i = key.indexOf(':');
    const [name, k] = i > 0 ? [key.slice(0, i), key.slice(i + 1)] : ['', key];
    const cache = name === 'cfg' ? this.cfgCache : name === 'key' ? this.keyCache : undefined;
    if (!cache) return { error: `unknown cache "${name}" (cfg:<tenant> | key:<sha256>)` };
    return cache.peek(k);
  }

  stats(): { caches: CacheStats[]; l2: string; ring?: unknown; shards: unknown; invalidator: ReturnType<ConfigInvalidator['status']> | null; invalidatorStartError?: string; lostInvalidationBoundMs?: number; replica: unknown } {
    return {
      caches: [this.cfgCache, this.keyCache].filter((c): c is CacheAside<any> => !!c).map((c) => c.stats()),
      l2: this.ring ? `ring ${this.ring.ring.status()}` : this.redis ? this.redis.status : 'off',
      ring: this.ring ? { ...this.ring.ring.describe(), follower: this.ring.status() } : undefined,
      invalidator: this.invalidator?.status() ?? null,
      invalidatorStartError: this.startError,
      lostInvalidationBoundMs: this.o.cfg ? lostInvalidationBoundMs(this.o.cfg) : undefined,
      replica: this.reads?.probe ? { maxLagMs: this.o.readRouting?.maxLagMs, ...this.reads.probe.current } : null,
      shards: this.shardRouter?.describe() ?? null,
    };
  }
}
