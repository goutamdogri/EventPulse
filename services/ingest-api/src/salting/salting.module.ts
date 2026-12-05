// S6-F7 (step 7a): hot-tenant salting at the producer.
//
// SaltingService holds the directory's hot list (packages/shard-router HotList): tenant -> K buckets. EventsService
// asks it for every event (synchronous map lookup) and encodeEvent keys a hot tenant's record tenant:bucket with
// bucket = murmur3(event_id) mod K (packages/kafka-config saltBucket). Refreshed by config.changed kind=hot_list
// (through the invalidation consumer of TenantCaches, when it runs) and by a poll of the directory epoch
// (HOT_LIST_POLL_MS). Directory down: the cached list keeps being used; never loaded = nothing salted.
//
//   GET /debug/hot-list    the list as this node salts with it (epoch, tenants, last error)
//
// SALTING=false, KAFKA_KEY_MODE=event or no directory URL known: no list (bucketsFor = 0 for everyone).
import { Controller, Get, Global, Inject, Injectable, Logger, Module } from '@nestjs/common';
import type { OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import { Counter, Registry } from '@prometheus-io/client';
import { HotList, openDirectory } from '@eventpulse/shard-router';
import type { DirectoryStore } from '@eventpulse/shard-router';
import type { TenantCaches } from '@eventpulse/config-invalidator';
import { CONFIG } from '../config.js';
import type { AppConfig } from '../config.js';
import { TENANT_CACHES } from '../tenant-cache/tenant-cache.module.js';

@Injectable()
export class SaltingService implements OnModuleInit, OnApplicationShutdown {
  readonly list?: HotList;
  private ownDirectory?: DirectoryStore;
  private readonly salted: Counter<string>;
  private readonly byClass: Counter<string>;
  private readonly log = new Logger('Salting');
  private readonly onEvent = (_ringId: string | null, epoch: number | null) => void this.list?.onEvent(epoch).catch(() => undefined);

  constructor(
    @Inject(CONFIG) private readonly cfg: AppConfig,
    @Inject(TENANT_CACHES) private readonly caches: TenantCaches,
    registry: Registry,
  ) {
    this.salted = new Counter({ name: 'ep_ingest_salted_events_total', help: 'Events produced with a salted key (tenant:bucket), by K (step 7a).', labelNames: ['buckets'], registers: [registry] });
    // S6-F8 (step 8): the share of traffic from hot (salted) tenants, next to the per-partition skew
    this.byClass = new Counter({ name: 'ep_ingest_tenant_class_events_total', help: 'Events produced by tenant class: hot (in the hot list, salted) | normal (step 8).', labelNames: ['tenant_class'], registers: [registry] });
    for (const c of ['hot', 'normal']) this.byClass.labels(c).inc(0);
    if (!cfg.salting.enabled || cfg.keyMode !== 'tenant') return;
    let directory = caches.directory;
    if (!directory && cfg.salting.directoryUrl) directory = this.ownDirectory = openDirectory({ url: cfg.salting.directoryUrl, name: 'ingest-api-hot', max: 1 });
    if (!directory) return;
    this.list = new HotList({ directory, service: 'ingest-api', pollMs: cfg.salting.pollMs, registry, log: (l) => this.log.log(l) });
  }

  async onModuleInit() {
    if (!this.list) return;
    this.caches.directoryEvents.on('hot_list', this.onEvent);
    await this.list.start();
  }

  async onApplicationShutdown() {
    this.caches.directoryEvents.off('hot_list', this.onEvent);
    this.list?.stop();
    await this.ownDirectory?.o.pool.end().catch(() => undefined);
  }

  /** K for this tenant's next event, 0 = not salted. Counted as salted when K > 0. */
  bucketsFor(tenantId: string): number {
    const k = this.list?.bucketsFor(tenantId) ?? 0;
    if (k > 0) this.salted.labels(String(k)).inc();
    this.byClass.labels(k > 0 ? 'hot' : 'normal').inc();
    return k;
  }

  describe() {
    if (!this.list) return { enabled: false, reason: !this.cfg.salting.enabled ? 'SALTING=false' : this.cfg.keyMode !== 'tenant' ? 'KAFKA_KEY_MODE=event (already spread)' : 'no directory URL' };
    return { enabled: true, ...this.list.describe() };
  }
}

@Controller('debug')
class SaltingController {
  constructor(private readonly salting: SaltingService) {}

  @Get('hot-list')
  hotList() {
    return this.salting.describe();
  }
}

@Global()
@Module({
  controllers: [SaltingController],
  providers: [SaltingService],
  exports: [SaltingService],
})
export class SaltingModule {}
