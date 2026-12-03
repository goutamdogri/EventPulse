import { Controller, Get, Param, Query, UseGuards } from '@nestjs/common';
import { AdminKeyGuard } from '../common/admin-key.guard.js';
import { tenantParam } from '../common/http.js';
import { UsageService } from './usage.service.js';

/** GET /v1/admin/tenants/:tenantId/usage?from=YYYY-MM-DD&to=YYYY-MM-DD (UTC days, inclusive; default the last 7). */
@Controller('v1/admin/tenants/:tenantId/usage')
@UseGuards(AdminKeyGuard)
export class UsageController {
  constructor(private readonly svc: UsageService) {}

  @Get()
  get(@Param('tenantId') tenantId: string, @Query('from') from?: string, @Query('to') to?: string) {
    return this.svc.get(tenantParam(tenantId), from || undefined, to || undefined);
  }
}
