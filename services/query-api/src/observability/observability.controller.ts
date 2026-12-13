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

  // /healthz and /readyz: packages/lifecycle (bootstrap.ts), in front of Nest's router.

  @Get('metrics')
  async metrics(@Res() res: Response) {
    res.set('content-type', this.m.registry.contentType).send(await this.m.registry.metrics());
  }
}
