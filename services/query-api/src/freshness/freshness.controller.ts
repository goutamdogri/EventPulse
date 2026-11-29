import { Controller, Get, UseGuards } from '@nestjs/common';
import { ApiKeyGuard } from '../common/auth.guard.js';
import { FreshnessProber } from './prober.js';

/** GET /v1/freshness: the prober's latest results (p50 / p99 over the last PROBE_SAMPLES, per path). Not tenant data. */
@Controller('v1/freshness')
@UseGuards(ApiKeyGuard)
export class FreshnessController {
  constructor(private readonly prober: FreshnessProber) {}

  @Get()
  get() {
    return this.prober.summary();
  }
}
