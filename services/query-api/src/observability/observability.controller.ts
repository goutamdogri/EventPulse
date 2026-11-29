import { Controller, Get, Res } from '@nestjs/common';
import type { Response } from 'express';
import { QueryRepository } from '../query/repository.js';
import { QueryMetrics } from './metrics.js';

@Controller()
export class ObservabilityController {
  constructor(
    private readonly repo: QueryRepository,
    private readonly m: QueryMetrics,
  ) {}

  @Get('healthz')
  health() {
    return { status: 'ok' };
  }

  /** Ready when ClickHouse answers as query_api (a SELECT 1: proves the user, the password and the network). */
  @Get('readyz')
  async ready(@Res() res: Response) {
    const ok = await this.repo.ch.ping().catch(() => false);
    res.status(ok ? 200 : 503).json({ status: ok ? 'ready' : 'not_ready', checks: { clickhouse: ok } });
  }

  @Get('metrics')
  async metrics(@Res() res: Response) {
    res.set('content-type', this.m.registry.contentType).send(await this.m.registry.metrics());
  }
}
