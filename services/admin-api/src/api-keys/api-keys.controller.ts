import { Body, Controller, Delete, Get, HttpCode, Param, Post, Res, UseGuards } from '@nestjs/common';
import type { Response } from 'express';
import { AdminKeyGuard } from '../common/admin-key.guard.js';
import { tenantParam } from '../common/http.js';
import { AdminMetrics } from '../observability/metrics.js';
import { ApiKeysService } from './api-keys.service.js';

@Controller('v1/admin/tenants/:tenantId/api-keys')
@UseGuards(AdminKeyGuard)
export class ApiKeysController {
  constructor(private readonly svc: ApiKeysService, private readonly metrics: AdminMetrics) {}

  @Get()
  list(@Param('tenantId') tenantId: string) {
    return this.svc.list(tenantParam(tenantId));
  }

  /** 201 with the key: the only response that ever contains it. */
  @Post()
  @HttpCode(201)
  async create(@Param('tenantId') tenantId: string, @Body() body: unknown, @Res({ passthrough: true }) res: Response) {
    const r = await this.metrics.track('api_key', () => this.svc.create(tenantParam(tenantId), body));
    res.setHeader('Cache-Control', 'no-store');
    return r;
  }

  @Delete(':keyHash')
  @HttpCode(200)
  revoke(@Param('tenantId') tenantId: string, @Param('keyHash') hash: string) {
    return this.metrics.track('api_key', () => this.svc.revoke(tenantParam(tenantId), hash));
  }
}
