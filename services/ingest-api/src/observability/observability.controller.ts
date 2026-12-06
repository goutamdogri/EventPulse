import { Controller, Get, Header } from '@nestjs/common';
import { MetricsService } from './metrics.service.js';
import { openMetricsContentType } from '@prometheus-io/client';

@Controller()
export class ObservabilityController {
  constructor(private readonly m: MetricsService) {}

  @Get('metrics')
  @Header('Content-Type', openMetricsContentType) // OpenMetrics registry: exemplars (Stage 7 step 2b)
  metrics() {
    return this.m.registry.metrics();
  }

  @Get('debug/stats')
  stats() {
    return this.m.snapshot();
  }
}
