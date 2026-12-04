// Stage 6 (step 2a, S6-F2): admin-api writes the replication heartbeat on the primary and probes the replica's lag.
//
//   HEARTBEAT_INTERVAL_MS   UPDATE replication_heartbeat every N ms on the primary (default 1000; 0 = off). Several
//                           admin-api instances may all write: the last write wins, harmless. (Step 3b also runs one in
//                           partition-maint, so the heartbeat does not depend on admin-api alone.)
//   DATABASE_URL_REPLICA    the replica (default: DATABASE_URL's PgBouncer <db>_ro entry; none for a direct URL)
//   LAG_PROBE_MS            probe the replica's staleness every N ms (default 1000; 0 = off)
//
// The replica pool and the probe are what step 2b's read router uses for tolerant reads.

import { Inject, Injectable, Logger } from '@nestjs/common';
import type { OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import type { Pool } from 'pg';
import { HeartbeatWriter, LagMetrics, ReplicaLagProbe, createPool } from '@eventpulse/pg';
import { CONFIG } from './config.js';
import type { AppConfig } from './config.js';
import { PG_POOL } from './db.module.js';
import { AdminMetrics } from './observability/metrics.js';

@Injectable()
export class ReplicationService implements OnModuleInit, OnApplicationShutdown {
  private readonly log = new Logger('Replication');
  readonly replicaPool?: Pool;
  readonly heartbeat: HeartbeatWriter;
  readonly probe?: ReplicaLagProbe;

  constructor(@Inject(PG_POOL) primary: Pool, @Inject(CONFIG) private readonly cfg: AppConfig, metrics: AdminMetrics) {
    const lag = new LagMetrics(metrics.registry);
    this.heartbeat = new HeartbeatWriter(primary, 'admin-api', cfg.heartbeatIntervalMs, lag);
    if (cfg.databaseUrlReplica) {
      this.replicaPool = createPool({ url: cfg.databaseUrlReplica, name: 'admin-api:replica', max: cfg.pgPoolMax, queryTimeoutMs: cfg.pgStatementTimeoutMs, onIdleError: () => undefined });
      this.probe = new ReplicaLagProbe(this.replicaPool, 'admin-api', cfg.lagProbeMs, lag);
    }
  }

  onModuleInit() {
    this.heartbeat.start();
    this.probe?.start();
    this.log.log(`heartbeat every ${this.cfg.heartbeatIntervalMs} ms; replica ${this.cfg.databaseUrlReplica ? `probe every ${this.cfg.lagProbeMs} ms` : 'not configured'}`);
  }

  async onApplicationShutdown() {
    this.heartbeat.stop();
    this.probe?.stop();
    await this.replicaPool?.end().catch(() => undefined);
  }

  stats() {
    return {
      heartbeat: { interval_ms: this.cfg.heartbeatIntervalMs, last_ok_at: this.heartbeat.lastOkAt, last_error: this.heartbeat.lastError },
      replica: this.probe ? { probe_ms: this.cfg.lagProbeMs, ...this.probe.current } : null,
    };
  }
}
