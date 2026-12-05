import { Module } from '@nestjs/common';
import { FaultInjector } from '@eventpulse/fault-injector';
import { CONFIG, ConfigModule } from './config.js';
import type { AppConfig } from './config.js';
import { DbModule } from './db.module.js';
import { ApiKeysController } from './api-keys/api-keys.controller.js';
import { ApiKeysService } from './api-keys/api-keys.service.js';
import { FAULT_INJECTOR, TenantWriteService } from './common/tenant-write.service.js';
import { EndpointsController } from './endpoints/endpoints.controller.js';
import { EndpointsService } from './endpoints/endpoints.service.js';
import { LimitsController } from './limits/limits.controller.js';
import { LimitsService } from './limits/limits.service.js';
import { AdminMetrics } from './observability/metrics.js';
import { FaultsController } from './observability/faults.controller.js';
import { ObservabilityController } from './observability/observability.controller.js';
import { RulesController } from './rules/rules.controller.js';
import { RulesService } from './rules/rules.service.js';
import { ConfigSerdeService } from './tenant-config/config-serde.service.js';
import { TenantConfigController } from './tenant-config/tenant-config.controller.js';
import { TenantConfigService } from './tenant-config/tenant-config.service.js';
import { Logger } from '@nestjs/common';
import { createRedis } from '@eventpulse/redis';
import { UsageController } from './usage/usage.controller.js';
import { AlertsController } from './alerts/alerts.controller.js';
import { AlertsService } from './alerts/alerts.service.js';
import { USAGE_REDIS, UsageService } from './usage/usage.service.js';
import { ReplicationService } from './replication.service.js';
import { READ_ROUTER, TENANT_DB } from './common/reads.js';
import { ShardedTenantDb, SingleTenantDb } from '@eventpulse/shard-router';
import { PG_POOL } from './db.module.js';
import type { Pool } from 'pg';
import { DirectoryController } from './directory/directory.controller.js';
import { CrossTenantController } from './cross-tenant/cross-tenant.controller.js';
import { DirectoryService } from './directory/directory.service.js';

@Module({
  imports: [ConfigModule, DbModule],
  controllers: [TenantConfigController, LimitsController, RulesController, EndpointsController, ApiKeysController, UsageController, AlertsController, ObservabilityController, FaultsController, DirectoryController, CrossTenantController],
  providers: [
    AdminMetrics,
    ConfigSerdeService,
    TenantWriteService,
    TenantConfigService,
    LimitsService,
    RulesService,
    EndpointsService,
    ApiKeysService,
    UsageService,
    AlertsService,
    ReplicationService,
    DirectoryService, // S6-F5 (step 5b)
    // S6-F2: every read goes through the router (common/reads.ts)
    { provide: READ_ROUTER, inject: [ReplicationService], useFactory: (r: ReplicationService) => r.reads.router },
    // S6-F5 (step 5c): tenant rows on their shards (directory placement), or the core database without a directory
    {
      provide: TENANT_DB,
      inject: [CONFIG, DirectoryService, ReplicationService, PG_POOL],
      useFactory: (c: AppConfig, d: DirectoryService, r: ReplicationService, core: Pool) => (c.sharding && d.router ? new ShardedTenantDb(d.router) : new SingleTenantDb(core, r.reads.router)),
    },
    {
      // S5-F3: the main Redis (ep-main), read only, for the usage counters ingest-api writes.
      provide: USAGE_REDIS,
      inject: [CONFIG],
      useFactory: (c: AppConfig) => {
        const r = createRedis(c.redis, { profile: 'background', name: 'admin-usage', log: new Logger('UsageRedis'), lazyConnect: true });
        r.on('error', () => undefined);
        return r;
      },
    },
    { provide: FAULT_INJECTOR, inject: [CONFIG], useFactory: (c: AppConfig) => new FaultInjector(c.faults) },
  ],
})
export class AppModule {}
