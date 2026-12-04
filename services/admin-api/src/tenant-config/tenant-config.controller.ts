import { Body, Controller, Get, Headers, HttpCode, Param, Put, Res, UseGuards } from '@nestjs/common';
import type { Response } from 'express';
import { AdminKeyGuard } from '../common/admin-key.guard.js';
import { AdminMetrics } from '../observability/metrics.js';
import { ifMatchParam, tenantParam } from '../common/http.js';
import { etagOf } from './if-match.js';
import { PutConfigDto } from './tenant-config.dto.js';
import { TenantConfigService } from './tenant-config.service.js';

@Controller('v1/admin/tenants/:tenantId/config')
@UseGuards(AdminKeyGuard)
export class TenantConfigController {
  constructor(private readonly svc: TenantConfigService, private readonly metrics: AdminMetrics) {}

  @Get()
  async get(@Param('tenantId') tenantId: string, @Res({ passthrough: true }) res: Response) {
    const v = await this.svc.get(tenantParam(tenantId));
    res.setHeader('ETag', etagOf(v.version));
    return v;
  }

  /** Replaces the whole config document. Validation errors are counted by the exception filter. */
  @Put()
  @HttpCode(200)
  async put(@Param('tenantId') tenantId: string, @Body() body: PutConfigDto, @Headers('if-match') ifMatchHeader: string | undefined, @Res({ passthrough: true }) res: Response) {
    const ifMatch = ifMatchParam(ifMatchHeader);
    const end = this.metrics.putSeconds.startTimer();
    const plain = JSON.parse(JSON.stringify(body.config)) as Record<string, unknown>; // class instance -> stored document
    const r = await this.metrics.track('tenant_config', () => this.svc.put(tenantParam(tenantId), plain, ifMatch));
    end();
    this.metrics.puts.labels('ok').inc();
    res.setHeader('ETag', etagOf(r.version));
    return r;
  }
}
