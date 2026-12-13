import { Module } from '@nestjs/common';
import { ApiKeyGuard } from './common/auth.guard.js';
import { ConfigModule } from './config.js';
import { FreshnessController } from './freshness/freshness.controller.js';
import { FreshnessProber } from './freshness/prober.js';
import { QueryMetrics } from './observability/metrics.js';
import { ObservabilityController } from './observability/observability.controller.js';
import { AggregatesController, TypesController } from './query/aggregates.controller.js';
import { AlertReads, AlertsController } from './alerts/alerts.controller.js';
import { EventsController } from './query/events.controller.js';
import { QueryRepository } from './query/repository.js';
import { TenantCacheController, tenantCacheProviders } from './tenant-cache/tenant-cache.js';
import { RealtimeController, realtimeProviders } from './realtime/realtime.controller.js';
import { UsageController } from './usage/usage.controller.js';

@Module({
  imports: [ConfigModule],
  controllers: [AggregatesController, TypesController, AlertsController, EventsController, FreshnessController, ObservabilityController, TenantCacheController, RealtimeController, UsageController],
  providers: [ApiKeyGuard, QueryMetrics, QueryRepository, FreshnessProber, AlertReads, ...tenantCacheProviders, ...realtimeProviders],
})
export class AppModule {}
