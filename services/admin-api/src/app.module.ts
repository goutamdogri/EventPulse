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

@Module({
  imports: [ConfigModule, DbModule],
  controllers: [TenantConfigController, LimitsController, RulesController, EndpointsController, ApiKeysController, ObservabilityController, FaultsController],
  providers: [
    AdminMetrics,
    ConfigSerdeService,
    TenantWriteService,
    TenantConfigService,
    LimitsService,
    RulesService,
    EndpointsService,
    ApiKeysService,
    { provide: FAULT_INJECTOR, inject: [CONFIG], useFactory: (c: AppConfig) => new FaultInjector(c.faults) },
  ],
})
export class AppModule {}
