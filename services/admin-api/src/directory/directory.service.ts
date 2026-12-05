// The shard directory in admin-api (Stage 6, step 5b, S6-F5): the DirectoryStore (every change in one directory
// transaction with the epoch bump, an audit row and config.changed kind=shard_map in the directory's outbox) and a
// ShardRouter (the map as this process routes with it; placement of new tenants).
//
// Errors -> HTTP: DirectoryUnavailableError 503 directory_unavailable (+ Retry-After), DirectoryConflictError 409,
// UnknownShardError / NotPlacedError 404.
import { ConflictException, HttpException, HttpStatus, Inject, Injectable, Logger, NotFoundException, ServiceUnavailableException } from '@nestjs/common';
import type { OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import type { Pool } from 'pg';
import { DirectoryConflictError, DirectoryUnavailableError, NotPlacedError, ScatterError, ShardRouter, UnknownShardError, openDirectory } from '@eventpulse/shard-router';
import type { DirectoryStore } from '@eventpulse/shard-router';
import { CONFIG } from '../config.js';
import type { AppConfig } from '../config.js';
import { PG_POOL } from '../db.module.js';
import { AdminMetrics } from '../observability/metrics.js';
import { ConfigSerdeService } from '../tenant-config/config-serde.service.js';

/** Directory errors as HTTP errors; anything else is rethrown as is. */
export function httpOf(e: unknown): unknown {
  if (e instanceof DirectoryUnavailableError) return new ServiceUnavailableException({ error: 'directory_unavailable', message: e.message });
  if (e instanceof DirectoryConflictError) return new ConflictException({ error: 'conflict', message: e.message });
  if (e instanceof UnknownShardError) return new NotFoundException({ error: 'unknown_shard', message: e.message });
  if (e instanceof NotPlacedError) return new NotFoundException({ error: 'not_found', message: `unknown tenant ${e.tenantId}` });
  if (e instanceof ScatterError) return new ServiceUnavailableException({ error: 'scatter_incomplete', message: e.message, failed_shards: e.failed, shards: e.shards });
  return e;
}

export async function viaHttp<T>(fn: () => Promise<T>): Promise<T> {
  try {
    return await fn();
  } catch (e) {
    throw httpOf(e);
  }
}

@Injectable()
export class DirectoryService implements OnModuleInit, OnApplicationShutdown {
  readonly store?: DirectoryStore;
  readonly router?: ShardRouter;
  private readonly log = new Logger('Directory');

  constructor(
    @Inject(CONFIG) private readonly cfg: AppConfig,
    @Inject(PG_POOL) private readonly core: Pool,
    private readonly serde: ConfigSerdeService,
    metrics: AdminMetrics,
  ) {
    const url = cfg.directory.url;
    if (!url) return;
    this.store = openDirectory({
      url,
      name: 'admin-api',
      max: 3,
      topic: cfg.directory.topic,
      // the serde is ready once the schema id is known (ConfigSerdeService retries in the background)
      encode: (e) => {
        if (!this.serde.serde.ready) throw new DirectoryUnavailableError('config.changed schema id not known yet (schema registry unreachable at startup?)');
        return this.serde.serde.encode(e);
      },
    });
    this.router = new ShardRouter({
      directory: this.store,
      service: 'admin-api',
      credentialsFrom: cfg.databaseUrl,
      pollMs: cfg.directory.pollMs,
      registry: metrics.registry,
      // S6-F5: step 2b routing on each shard that has a replica (s1); same REPLICA_MAX_LAG_MS / LAG_PROBE_MS
      readRouting: cfg.readRouting.replicaUrl ? { maxLagMs: cfg.readRouting.maxLagMs, probeMs: cfg.readRouting.probeMs } : undefined,
      queryTimeoutMs: cfg.pgStatementTimeoutMs || undefined,
      log: (l) => this.log.log(l),
    });
  }

  async onModuleInit() {
    await this.router?.start();
  }

  async onApplicationShutdown() {
    await this.router?.stop();
    await this.store?.o.pool.end().catch(() => undefined);
  }

  /** The store and router, or 503 when no directory is configured. */
  need(): { store: DirectoryStore; router: ShardRouter } {
    if (!this.store || !this.router) throw new HttpException({ error: 'directory_unavailable', message: 'no shard directory configured (DIRECTORY_URL)' }, HttpStatus.SERVICE_UNAVAILABLE);
    return { store: this.store, router: this.router };
  }

  /** After a change of ours: route with it at once (other processes learn it from the event or their poll). */
  async refreshed<T>(r: T): Promise<T> {
    await this.router?.refresh('manual').catch(() => undefined);
    return r;
  }

  /**
   * Create a tenant: place it in the directory first (override > ring over active shards; idempotent), then its row
   * on THAT shard (step 5c; the core database with SHARDING=off). Directory down -> 503 directory_unavailable and
   * nothing is created.
   */
  async createTenant(tenantId: string, name: string, operator: string) {
    const { router } = this.need();
    const placed = await viaHttp(() => router.placeNewTenant(tenantId, operator));
    const pool = this.cfg.sharding ? router.pool(placed.shard.shardId, 'txn') : this.core;
    const r = await pool.query('INSERT INTO tenants (tenant_id, name) VALUES ($1, $2) ON CONFLICT (tenant_id) DO NOTHING RETURNING tenant_id', [tenantId, name]);
    return { tenant_id: tenantId, created: (r.rowCount ?? 0) > 0, shard_id: placed.shard.shardId, placement_created: placed.created, map_epoch: router.epoch() };
  }
}
