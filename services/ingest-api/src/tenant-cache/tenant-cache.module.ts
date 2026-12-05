// S5-F5 (step 2b): tenant config and API keys through the cache, invalidated by config.changed.
// The wiring itself is packages/config-invalidator TenantCaches (shared with query-api).
//
//   KEY_RESOLVER          ApiKeyGuard: key:{sha256} cache (AUTH_SOURCE=postgres), API_KEYS fallback
//   TenantConfigService   cfg:{tenant}: config + effective limits (the limiter, step 4, reads it per request)
//   GET /debug/cache                    stats of both caches, L2 status, the invalidation consumer
//   GET /debug/cache?key=cfg:acme       what L1 / L2 hold for one key (key:<sha256> for API keys)
//   GET /debug/tenant-config/:tenantId  the config as this node serves it (through the cache)
import { Controller, Get, Global, Inject, Injectable, Logger, Module, NotFoundException, Param, Query } from '@nestjs/common';
import type { OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import { Registry } from '@prometheus-io/client';
import { RedisMetrics } from '@eventpulse/redis';
import { TenantCaches } from '@eventpulse/config-invalidator';
import type { KeyResolver } from '@eventpulse/tenant-auth';
import type { TenantConfig } from '@eventpulse/tenant-config';
import { CONFIG } from '../config.js';
import type { AppConfig } from '../config.js';

export const TENANT_CACHES = Symbol('TENANT_CACHES');
export const KEY_RESOLVER = Symbol('KEY_RESOLVER');

export function createTenantCaches(cfg: AppConfig, registry: Registry, redisMetrics?: RedisMetrics): TenantCaches {
  const log = new Logger('TenantCache');
  return new TenantCaches({
    service: 'ingest-api',
    databaseUrl: cfg.auth.databaseUrl,
    readRouting: cfg.auth.readRouting, // S6-F2
    pgPoolMax: cfg.cache.pgPoolMax,
    authSource: cfg.auth.source,
    apiKeys: cfg.apiKeys,
    shared: cfg.cache.shared,
    cfg: cfg.cache.cfg,
    keys: cfg.cache.keys,
    invalidator: cfg.cache.invalidator,
    kafka: cfg.kafka,
    schemaRegistry: { url: cfg.schema.registryUrl, timeoutMs: cfg.schema.registryTimeoutMs },
    registry,
    redisMetrics,
    rings: cfg.rings,
    sharding: cfg.sharding, // S6-F5 (step 5c): tenant reads on the shards
    log: (l) => log.log(l),
  });
}

@Injectable()
export class TenantConfigService {
  constructor(@Inject(TENANT_CACHES) private readonly caches: TenantCaches) {}

  /** The tenant's config (version, config, effective limits, endpoint ids), or null for an unknown tenant. */
  get(tenantId: string): Promise<TenantConfig | null> {
    return this.caches.tenantConfig(tenantId);
  }
}

@Injectable()
class TenantCacheLifecycle implements OnModuleInit, OnApplicationShutdown {
  constructor(@Inject(TENANT_CACHES) private readonly caches: TenantCaches) {}
  async onModuleInit() {
    await this.caches.startAndRoute(); // S6-F5: the first shard map before traffic (bounded wait)
  }
  async onApplicationShutdown() {
    await this.caches.stop();
  }
}

@Controller('debug')
class TenantCacheController {
  constructor(
    @Inject(TENANT_CACHES) private readonly caches: TenantCaches,
    private readonly tenantConfig: TenantConfigService,
  ) {}

  @Get('cache')
  cache(@Query('key') key?: string) {
    return key ? this.caches.peek(key) : this.caches.stats();
  }

  @Get('tenant-config/:tenantId')
  async config(@Param('tenantId') tenantId: string) {
    const c = await this.tenantConfig.get(tenantId);
    if (!c) throw new NotFoundException(`unknown tenant ${tenantId}`);
    return c;
  }
}

@Global()
@Module({
  controllers: [TenantCacheController],
  providers: [
    { provide: TENANT_CACHES, inject: [CONFIG, Registry, RedisMetrics], useFactory: createTenantCaches },
    { provide: KEY_RESOLVER, inject: [TENANT_CACHES], useFactory: (c: TenantCaches): KeyResolver => c.resolver },
    TenantConfigService,
    TenantCacheLifecycle,
  ],
  exports: [TENANT_CACHES, KEY_RESOLVER, TenantConfigService],
})
export class TenantCacheModule {}
