// Stage 6 (S6-F2): admin-api writes the replication heartbeat on the primary (step 2a) and routes its reads (step 2b).
//
//   HEARTBEAT_INTERVAL_MS   UPDATE replication_heartbeat every N ms on the primary (default 1000; 0 = off). Several
//                           admin-api instances may all write: the last write wins, harmless.
//   DATABASE_URL_REPLICA / READ_REPLICA / REPLICA_MAX_LAG_MS / LAG_PROBE_MS
//                           the replica, its lag probe and the ReadRouter (packages/pg createReplicaReads)
//
// READ_ROUTER (common/reads.ts) is this service's router: every read of admin-api goes through it.

import { Inject, Injectable, Logger } from '@nestjs/common';
import type { OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import type { Pool } from 'pg';
import { HeartbeatWriter, createReplicaReads, lagMetricsFor, readRouterMetricsFor } from '@eventpulse/pg';
import type { ReplicaReads } from '@eventpulse/pg';
import { CONFIG } from './config.js';
import type { AppConfig } from './config.js';
import { PG_POOL } from './db.module.js';
import { AdminMetrics } from './observability/metrics.js';

@Injectable()
export class ReplicationService implements OnModuleInit, OnApplicationShutdown {
  private readonly log = new Logger('Replication');
  readonly heartbeat: HeartbeatWriter;
  readonly reads: ReplicaReads;

  constructor(@Inject(PG_POOL) primary: Pool, @Inject(CONFIG) private readonly cfg: AppConfig, metrics: AdminMetrics) {
    const lag = lagMetricsFor(metrics.registry); // shared with the shard router's per-shard reads (S6-F5)
    this.heartbeat = new HeartbeatWriter(primary, 'admin-api', cfg.heartbeatIntervalMs, lag);
    this.reads = createReplicaReads({
      service: 'admin-api',
      primary,
      config: cfg.readRouting,
      metrics: { lag, router: readRouterMetricsFor(metrics.registry) },
      poolMax: cfg.pgPoolMax,
      queryTimeoutMs: cfg.pgStatementTimeoutMs,
    });
  }

  onModuleInit() {
    this.heartbeat.start();
    this.reads.start();
    const r = this.cfg.readRouting;
    this.log.log(`heartbeat every ${this.cfg.heartbeatIntervalMs} ms; replica ${r.replicaUrl ? `on (max lag ${r.maxLagMs} ms, probe every ${r.probeMs} ms)` : 'off: every read on the primary'}`);
  }

  async onApplicationShutdown() {
    this.heartbeat.stop();
    await this.reads.stop();
  }

  stats() {
    const r = this.cfg.readRouting;
    return {
      heartbeat: { interval_ms: this.cfg.heartbeatIntervalMs, last_ok_at: this.heartbeat.lastOkAt, last_error: this.heartbeat.lastError },
      replica: this.reads.probe ? { max_lag_ms: r.maxLagMs, probe_ms: r.probeMs, ...this.reads.probe.current } : null,
    };
  }
}
