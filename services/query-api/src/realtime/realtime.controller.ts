// POST /v1/realtime/ticket (Stage 9, S9-F5). The logic is TicketIssuer; this is the HTTP layer and the wiring.
import { Controller, HttpCode, Inject, Injectable, Logger, Post, Req, Res, UseGuards } from '@nestjs/common';
import type { OnApplicationShutdown } from '@nestjs/common';
import type { Request, Response } from 'express';
import { Registry } from '@prometheus-io/client';
import { LimiterMetrics, ResilientLimiter, createLimiter } from '@eventpulse/ratelimit';
import { RedisMetrics, SingleRedis, closeRedis, createRedis } from '@eventpulse/redis';
import type { Redis } from '@eventpulse/redis';
import { ApiKeyGuard, TenantId } from '../common/auth.guard.js';
import { CONFIG } from '../config.js';
import type { AppConfig } from '../config.js';
import { QueryMetrics } from '../observability/metrics.js';
import { TicketIssuer } from './ticket-issuer.js';

export const TICKET_ISSUER = Symbol('TICKET_ISSUER');

@Controller('v1/realtime')
@UseGuards(ApiKeyGuard)
export class RealtimeController {
  constructor(
    @Inject(TICKET_ISSUER) private readonly issuer: TicketIssuer,
    private readonly m: QueryMetrics,
  ) {}

  @Post('ticket')
  @HttpCode(201)
  async ticket(@TenantId() tenant: string, @Req() req: Request, @Res() res: Response) {
    const r = await this.issuer.issue(tenant, req.headers['authorization']);
    this.m.ticketsIssued.labels(r.result).inc();
    res.status(r.status).set(r.headers).json(r.body);
  }
}

/** Owns the limiter's Redis client (main Redis, REDIS_*), closed on shutdown. */
@Injectable()
export class TicketIssuerHolder implements OnApplicationShutdown {
  readonly issuer: TicketIssuer;
  private readonly redis: Redis | null;

  constructor(@Inject(CONFIG) cfg: AppConfig, m: QueryMetrics) {
    const rt = cfg.realtime;
    const log = new Logger('RealtimeTickets');
    if (!rt.keys) log.warn('REALTIME_TICKET_KEYS unset: POST /v1/realtime/ticket answers 503 realtime_not_configured');
    if (rt.keys && rt.limiter.enabled) {
      const registry: Registry = m.registry;
      this.redis = createRedis(rt.limiter.redis, { profile: 'hot', name: 'ticket-limiter', metrics: new RedisMetrics(registry), log: { log: (s) => log.log(s), warn: (s) => log.warn(s) } });
      const metrics = new LimiterMetrics(registry);
      const inner = createLimiter('token', { backend: 'redis', redis: new SingleRedis(this.redis), metrics });
      this.issuer = new TicketIssuer(rt, new ResilientLimiter(inner, { ...rt.limiter.failure, name: 'ticket', metrics }));
    } else {
      this.redis = null;
      this.issuer = new TicketIssuer(rt, null);
    }
  }

  async onApplicationShutdown() {
    if (this.redis) await closeRedis(this.redis);
  }
}

export const realtimeProviders = [TicketIssuerHolder, { provide: TICKET_ISSUER, inject: [TicketIssuerHolder], useFactory: (h: TicketIssuerHolder) => h.issuer }];
