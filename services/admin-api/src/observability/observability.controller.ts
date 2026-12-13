import { Controller, Get, Header, Inject } from '@nestjs/common';
import type { Pool } from 'pg';
import { FaultInjector } from '@eventpulse/fault-injector';
import { CONFIG } from '../config.js';
import type { AppConfig } from '../config.js';
import { PG_POOL } from '../db.module.js';
import { ConfigSerdeService } from '../tenant-config/config-serde.service.js';
import { FAULT_INJECTOR } from '../common/tenant-write.service.js';
import { AdminMetrics } from './metrics.js';
import { ReplicationService } from '../replication.service.js';
import { openMetricsContentType } from '@prometheus-io/client';

@Controller()
export class ObservabilityController {
  constructor(
    private readonly metrics: AdminMetrics,
    private readonly serde: ConfigSerdeService,
    @Inject(PG_POOL) private readonly pool: Pool,
    @Inject(CONFIG) private readonly cfg: AppConfig,
    @Inject(FAULT_INJECTOR) private readonly faults: FaultInjector,
    private readonly replication: ReplicationService,
  ) {}

  @Get('metrics')
  @Header('Content-Type', openMetricsContentType) // OpenMetrics registry: exemplars (Stage 7 step 2b)
  metrics_() {
    return this.metrics.registry.metrics();
  }

  // /healthz and /readyz: packages/lifecycle (bootstrap.ts), in front of Nest's router.

  @Get('debug/stats')
  stats() {
    return {
      config_topic: this.cfg.configTopic,
      schema_id: this.serde.serde.serde.writerId ?? null,
      pg_pool: { max: this.cfg.pgPoolMax, total: this.pool.totalCount, idle: this.pool.idleCount, waiting: this.pool.waitingCount },
      faults: this.faults.describe(),
      replication: this.replication.stats(), // S6-F2
    };
  }
}
