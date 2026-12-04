import { Body, Controller, Delete, Get, Headers, HttpCode, Param, Post, Put, Query, Res, UseGuards } from '@nestjs/common';
import type { Response } from 'express';
import { AdminKeyGuard } from '../common/admin-key.guard.js';
import { boolQuery, ifMatchParam, setEtag, tenantParam } from '../common/http.js';
import { AdminMetrics } from '../observability/metrics.js';
import { EndpointsService } from './endpoints.service.js';

@Controller('v1/admin/tenants/:tenantId/endpoints')
@UseGuards(AdminKeyGuard)
export class EndpointsController {
  constructor(private readonly svc: EndpointsService, private readonly metrics: AdminMetrics) {}

  @Get()
  list(@Param('tenantId') tenantId: string) {
    return this.svc.list(tenantParam(tenantId));
  }

  /** S5-F8: breaker state (per notifier instance) and the last hour of deliveries. */
  @Get(':endpointId/health')
  health(@Param('tenantId') tenantId: string, @Param('endpointId') id: string) {
    return this.svc.health(tenantParam(tenantId), id);
  }

  @Get(':endpointId')
  async get(@Param('tenantId') tenantId: string, @Param('endpointId') id: string, @Res({ passthrough: true }) res: Response) {
    const v = await this.svc.get(tenantParam(tenantId), id);
    setEtag(res, v.version);
    return v;
  }

  /** 201 with the signing secret: the only response that ever contains it. */
  @Post()
  @HttpCode(201)
  async create(@Param('tenantId') tenantId: string, @Body() body: unknown, @Res({ passthrough: true }) res: Response) {
    const t = tenantParam(tenantId);
    const r = await this.metrics.track('endpoint', () => this.svc.create(t, body));
    setEtag(res, r.version);
    res.setHeader('Location', `/v1/admin/tenants/${t}/endpoints/${r.endpoint_id}`);
    res.setHeader('Cache-Control', 'no-store');
    return r;
  }

  @Put(':endpointId')
  @HttpCode(200)
  async replace(@Param('tenantId') tenantId: string, @Param('endpointId') id: string, @Body() body: unknown, @Headers('if-match') im: string | undefined, @Res({ passthrough: true }) res: Response) {
    const ifMatch = ifMatchParam(im);
    const r = await this.metrics.track('endpoint', () => this.svc.replace(tenantParam(tenantId), id, body, ifMatch));
    setEtag(res, r.version);
    return r;
  }

  /** S5-F9: 200 with the new secret (the only response that contains it); If-Match optional. */
  @Post(':endpointId/rotate-secret')
  @HttpCode(200)
  async rotate(@Param('tenantId') tenantId: string, @Param('endpointId') id: string, @Headers('if-match') im: string | undefined, @Res({ passthrough: true }) res: Response) {
    const ifMatch = ifMatchParam(im);
    const r = await this.metrics.track('endpoint', () => this.svc.rotateSecret(tenantParam(tenantId), id, ifMatch));
    setEtag(res, r.version);
    res.setHeader('Cache-Control', 'no-store');
    return r;
  }

  @Delete(':endpointId')
  @HttpCode(200)
  async remove(@Param('tenantId') tenantId: string, @Param('endpointId') id: string, @Query('force') force: string | undefined, @Headers('if-match') im: string | undefined) {
    const ifMatch = ifMatchParam(im);
    const f = boolQuery('force', force) ?? false;
    return this.metrics.track('endpoint', () => this.svc.remove(tenantParam(tenantId), id, ifMatch, f));
  }
}
