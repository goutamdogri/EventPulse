import { Body, Controller, Delete, Get, Headers, HttpCode, Param, Put, Res, UseGuards } from '@nestjs/common';
import type { Response } from 'express';
import { AdminKeyGuard } from '../common/admin-key.guard.js';
import { ifMatchParam, setEtag, tenantParam } from '../common/http.js';
import { AdminMetrics } from '../observability/metrics.js';
import { LimitsService } from './limits.service.js';

@Controller('v1/admin/tenants/:tenantId/limits')
@UseGuards(AdminKeyGuard)
export class LimitsController {
  constructor(private readonly svc: LimitsService, private readonly metrics: AdminMetrics) {}

  @Get()
  async get(@Param('tenantId') tenantId: string, @Res({ passthrough: true }) res: Response) {
    const v = await this.svc.get(tenantParam(tenantId));
    setEtag(res, v.version);
    return v;
  }

  /** Replaces the whole limits document (every field). The body is the document itself, not wrapped. */
  @Put()
  @HttpCode(200)
  async put(@Param('tenantId') tenantId: string, @Body() body: unknown, @Headers('if-match') im: string | undefined, @Res({ passthrough: true }) res: Response) {
    const ifMatch = ifMatchParam(im);
    const r = await this.metrics.track('limits', () => this.svc.put(tenantParam(tenantId), body, ifMatch));
    setEtag(res, r.version);
    return r;
  }

  /** Back to the defaults. */
  @Delete()
  @HttpCode(200)
  async reset(@Param('tenantId') tenantId: string, @Headers('if-match') im: string | undefined, @Res({ passthrough: true }) res: Response) {
    const ifMatch = ifMatchParam(im);
    const r = await this.metrics.track('limits', () => this.svc.reset(tenantParam(tenantId), ifMatch));
    setEtag(res, r.version);
    return r;
  }
}
