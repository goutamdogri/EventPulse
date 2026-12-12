// Stage 9 (S9-F7): the dashboard's Alerts view and rule labels, tenant-scoped through the API key (ApiKeyGuard).
//
//   GET /v1/alerts[?state=FIRING]                                      every rule with its current alert state + counts
//   GET /v1/alerts/history?from=&to=[&rule_id=][&limit=100][&cursor=]  alert_transitions, newest first, keyset pages
//   GET /v1/rules                                                      id, name, enabled, what it watches, threshold
//
// The reads are packages/alert-reads, shared with admin-api (S5-F7): the rule engine's Redis mirror on the main Redis
// first, Postgres on the tenant's shard (the TenantDb of the API key cache, packages/config-invalidator) when it
// misses. No tenant database (AUTH_SOURCE=env without DATABASE_URL): 503 tenant_store_unavailable.
import { Controller, Get, Inject, Injectable, Logger, NotFoundException, Query, ServiceUnavailableException, UseGuards } from '@nestjs/common';
import type { OnApplicationShutdown } from '@nestjs/common';
import { UnknownTenantError, alertHistory, listAlerts, listRules } from '@eventpulse/alert-reads';
import type { HistoryPosition, RedisReader, TenantReader } from '@eventpulse/alert-reads';
import type { TenantCaches } from '@eventpulse/config-invalidator';
import { closeRedis, createRedis } from '@eventpulse/redis';
import type { Redis } from '@eventpulse/redis';
import { ApiKeyGuard, TenantId } from '../common/auth.guard.js';
import { CONFIG } from '../config.js';
import type { AppConfig } from '../config.js';
import { QueryMetrics } from '../observability/metrics.js';
import { CursorCodec } from '../query/cursor.js';
import { BadRequest, iso, parseAlertState, parseHistoryQuery } from '../query/range.js';
import { TENANT_CACHES } from '../tenant-cache/tenant-cache.js';

/** The tenant database (of the key cache) and the main Redis (lazily connected, read only), closed on shutdown. */
@Injectable()
export class AlertReads implements OnApplicationShutdown {
  readonly db: TenantReader | null;
  readonly redis: Redis;

  constructor(@Inject(CONFIG) cfg: AppConfig, @Inject(TENANT_CACHES) caches: TenantCaches, m: QueryMetrics) {
    this.db = (caches.tenantDb as TenantReader | undefined) ?? null;
    const log = new Logger('AlertsRedis');
    this.redis = createRedis(cfg.alertsRedis, { profile: 'background', name: 'alert-mirror', metrics: m.redis, log: { log: (s) => log.log(s), warn: (s) => log.warn(s) }, lazyConnect: true });
    this.redis.on('error', () => undefined); // a Redis outage means Postgres, never an unhandled error
  }

  tenantDb(): TenantReader {
    if (!this.db) throw new ServiceUnavailableException({ statusCode: 503, error: 'Service Unavailable', message: 'no tenant database configured (DATABASE_URL)', reason: 'tenant_store_unavailable' });
    return this.db;
  }

  async onApplicationShutdown(): Promise<void> {
    await closeRedis(this.redis).catch(() => undefined);
  }
}

const notFound = (e: unknown): never => {
  if (e instanceof UnknownTenantError) throw new NotFoundException(e.message);
  throw e;
};
const ms = (t0: number) => Math.round(performance.now() - t0);

@Controller('v1')
@UseGuards(ApiKeyGuard)
export class AlertsController {
  private readonly cursors: CursorCodec;

  constructor(
    private readonly reads: AlertReads,
    @Inject(CONFIG) private readonly cfg: AppConfig,
  ) {
    this.cursors = new CursorCodec(cfg.cursorSecret);
  }

  @Get('alerts')
  async alerts(@TenantId() tenant: string, @Query('state') state?: string) {
    const t0 = performance.now();
    const st = parseAlertState(state);
    const r = await listAlerts(this.reads.tenantDb(), this.reads.redis as unknown as RedisReader, tenant, st).catch(notFound);
    const sources = { redis: 0, postgres: 0, none: 0 };
    for (const a of r.alerts) sources[a.source]++;
    return { counts: r.counts, alerts: r.alerts, meta: { query_ms: ms(t0), state: st ?? null, sources } };
  }

  @Get('alerts/history')
  async history(@TenantId() tenant: string, @Query() q: Record<string, unknown>) {
    const t0 = performance.now();
    const p = parseHistoryQuery(q, this.cfg.limits);
    // A cursor is bound to the query it came from: another range or rule is a 400, not a silently wrong page.
    let after: HistoryPosition | undefined;
    if (p.cursor) {
      const o = this.cursors.decodeObject('alert_history', p.cursor);
      if (o.f !== p.from || o.t !== p.to || (o.r ?? null) !== (p.ruleId ?? null)) throw new BadRequest('cursor belongs to another query (from, to, rule_id)');
      after = o.a as HistoryPosition;
    }
    const r = await alertHistory(this.reads.tenantDb(), tenant, { ruleId: p.ruleId, from: p.from, to: p.to, limit: p.limit, after }).catch(notFound);
    const next = r.next ? this.cursors.encodeObject('alert_history', { f: p.from, t: p.to, r: p.ruleId ?? null, a: r.next }) : null;
    return { from: iso(p.from), to: iso(p.to), rule_id: p.ruleId ?? null, transitions: r.transitions, next_cursor: next, meta: { query_ms: ms(t0), limit: p.limit } };
  }

  @Get('rules')
  async rules(@TenantId() tenant: string) {
    const t0 = performance.now();
    const rules = await listRules(this.reads.tenantDb(), tenant);
    return { rules, meta: { query_ms: ms(t0) } };
  }
}
