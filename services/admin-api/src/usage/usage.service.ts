// S5-F3 (step 5): per-tenant daily usage written by ingest-api (usage:{tenant}:<yyyymmdd> in the main Redis, see
// packages/ratelimit/src/usage.ts), read here so "counted per tenant" is queryable without Prometheus.
import { BadRequestException, Inject, Injectable, NotFoundException, OnApplicationShutdown, ServiceUnavailableException } from '@nestjs/common';
import type { Pool } from 'pg';
import type { Redis } from 'ioredis';
import { closeRedis } from '@eventpulse/redis';
import { UsageRangeError, readUsage, usageRange } from '@eventpulse/ratelimit';
import type { UsageReport } from '@eventpulse/ratelimit';
import { PG_POOL } from '../db.module.js';

export const USAGE_REDIS = Symbol('USAGE_REDIS');

@Injectable()
export class UsageService implements OnApplicationShutdown {
  constructor(
    @Inject(PG_POOL) private readonly pool: Pool,
    @Inject(USAGE_REDIS) private readonly redis: Redis,
  ) {}

  async get(tenantId: string, from?: string, to?: string): Promise<UsageReport> {
    let range;
    try {
      range = usageRange(from, to);
    } catch (e) {
      if (e instanceof UsageRangeError) throw new BadRequestException(e.message);
      throw e;
    }
    const t = await this.pool.query('SELECT 1 FROM tenants WHERE tenant_id = $1', [tenantId]);
    if (t.rowCount === 0) throw new NotFoundException(`unknown tenant ${tenantId}`);
    try {
      return await readUsage(this.redis, tenantId, range);
    } catch (e) {
      throw new ServiceUnavailableException({ error: 'unavailable', message: `usage store unavailable: ${(e as Error).message}` });
    }
  }

  async onApplicationShutdown() {
    await closeRedis(this.redis);
  }
}
