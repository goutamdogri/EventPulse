import { Body, Controller, Delete, Get, Headers, HttpCode, Param, Patch, Post, Put, Query, Res, UseGuards } from '@nestjs/common';
import type { Response } from 'express';
import { AdminKeyGuard } from '../common/admin-key.guard.js';
import { boolQuery, ifMatchParam, setEtag, tenantParam } from '../common/http.js';
import { AdminMetrics } from '../observability/metrics.js';
import { RulesService } from './rules.service.js';

@Controller('v1/admin/tenants/:tenantId/rules')
@UseGuards(AdminKeyGuard)
export class RulesController {
  constructor(private readonly svc: RulesService, private readonly metrics: AdminMetrics) {}

  @Get()
  list(@Param('tenantId') tenantId: string, @Query('enabled') enabled: string | undefined) {
    return this.svc.list(tenantParam(tenantId), boolQuery('enabled', enabled));
  }

  @Get(':ruleId')
  async get(@Param('tenantId') tenantId: string, @Param('ruleId') ruleId: string, @Res({ passthrough: true }) res: Response) {
    const v = await this.svc.get(tenantParam(tenantId), ruleId);
    setEtag(res, v.version);
    return v;
  }

  @Post()
  @HttpCode(201)
  async create(@Param('tenantId') tenantId: string, @Body() body: unknown, @Res({ passthrough: true }) res: Response) {
    const t = tenantParam(tenantId);
    const r = await this.metrics.track('rule', () => this.svc.create(t, body));
    setEtag(res, r.version);
    res.setHeader('Location', `/v1/admin/tenants/${t}/rules/${r.rule_id}`);
    return r;
  }

  @Put(':ruleId')
  @HttpCode(200)
  async replace(@Param('tenantId') tenantId: string, @Param('ruleId') ruleId: string, @Body() body: unknown, @Headers('if-match') im: string | undefined, @Res({ passthrough: true }) res: Response) {
    const ifMatch = ifMatchParam(im);
    const r = await this.metrics.track('rule', () => this.svc.replace(tenantParam(tenantId), ruleId, body, ifMatch));
    setEtag(res, r.version);
    return r;
  }

  @Patch(':ruleId')
  @HttpCode(200)
  async patch(@Param('tenantId') tenantId: string, @Param('ruleId') ruleId: string, @Body() body: unknown, @Headers('if-match') im: string | undefined, @Res({ passthrough: true }) res: Response) {
    const ifMatch = ifMatchParam(im);
    const r = await this.metrics.track('rule', () => this.svc.patch(tenantParam(tenantId), ruleId, body, ifMatch));
    setEtag(res, r.version);
    return r;
  }

  @Delete(':ruleId')
  @HttpCode(200)
  async remove(@Param('tenantId') tenantId: string, @Param('ruleId') ruleId: string, @Headers('if-match') im: string | undefined) {
    const ifMatch = ifMatchParam(im);
    return this.metrics.track('rule', () => this.svc.remove(tenantParam(tenantId), ruleId, ifMatch));
  }
}
