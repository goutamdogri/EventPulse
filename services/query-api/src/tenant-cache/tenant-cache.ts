// S5-F5 (step 2b): API keys through the key:{sha256} cache (L1 + redis-cache), invalidated by config.changed kind
// api_key, so a revoked key stops working within the invalidation lag (AUTH_CACHE_TTL_MS bounds it if the event is
// lost). query-api reads no tenant config: only the key cache. Wiring: packages/config-invalidator TenantCaches.
//
//   GET /debug/cache[?key=key:<sha256>]   cache stats / one key, and the invalidation consumer
import { Controller, Get, Inject, Injectable, Logger, Query } from '@nestjs/common';
import type { OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import { TenantCaches } from '@eventpulse/config-invalidator';
import { CONFIG } from '../config.js';
import type { AppConfig } from '../config.js';
import { QueryMetrics } from '../observability/metrics.js';

export const TENANT_CACHES = Symbol('TENANT_CACHES');
export const KEY_RESOLVER = Symbol('KEY_RESOLVER');

export function createTenantCaches(cfg: AppConfig, m: QueryMetrics): TenantCaches {
  const log = new Logger('TenantCache');
  return new TenantCaches({
    service: 'query-api',
    databaseUrl: cfg.auth.databaseUrl,
    readRouting: cfg.auth.readRouting, // S6-F2
    pgPoolMax: cfg.cache.pgPoolMax,
    authSource: cfg.auth.source,
    apiKeys: cfg.auth.apiKeys,
    shared: cfg.cache.shared,
    cfg: false,
    keys: cfg.cache.keys,
    invalidator: cfg.cache.invalidator,
    kafka: cfg.cache.kafka,
    schemaRegistry: cfg.cache.schemaRegistry,
    registry: m.registry,
    rings: cfg.rings,
    sharding: cfg.sharding, // S6-F5 (step 5c): tenant reads on the shards
    log: (l) => log.log(l),
  });
}

@Injectable()
export class TenantCacheLifecycle implements OnModuleInit, OnApplicationShutdown {
  constructor(@Inject(TENANT_CACHES) private readonly caches: TenantCaches) {}
  async onModuleInit() {
    await this.caches.startAndRoute(); // S6-F5: the first shard map before traffic (bounded wait)
  }
  async onApplicationShutdown() {
    await this.caches.stop();
  }
}

@Controller('debug')
export class TenantCacheController {
  constructor(@Inject(TENANT_CACHES) private readonly caches: TenantCaches) {}

  @Get('cache')
  cache(@Query('key') key?: string) {
    return key ? this.caches.peek(key) : this.caches.stats();
  }
}

export const tenantCacheProviders = [
  { provide: TENANT_CACHES, inject: [CONFIG, QueryMetrics], useFactory: createTenantCaches },
  { provide: KEY_RESOLVER, inject: [TENANT_CACHES], useFactory: (c: TenantCaches) => c.resolver },
  TenantCacheLifecycle,
];
