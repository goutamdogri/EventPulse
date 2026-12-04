import { BadRequestException, Controller, Get, Param, Query, UseGuards } from '@nestjs/common';
import { RULE_ID_RE } from '@eventpulse/rules';
import { AdminKeyGuard } from '../common/admin-key.guard.js';
import { tenantParam } from '../common/http.js';
import { AlertsService } from './alerts.service.js';

/**
 * S5-F7: GET /v1/admin/tenants/:tenantId/alerts[?state=FIRING]   every rule with its current alert state
 *        GET /v1/admin/tenants/:tenantId/alerts/history[?rule_id=&limit=100]   alert_transitions, newest first
 */
@Controller('v1/admin/tenants/:tenantId/alerts')
@UseGuards(AdminKeyGuard)
export class AlertsController {
  constructor(private readonly svc: AlertsService) {}

  @Get()
  list(@Param('tenantId') tenantId: string, @Query('state') state?: string) {
    return this.svc.list(tenantParam(tenantId), state || undefined);
  }

  @Get('history')
  history(@Param('tenantId') tenantId: string, @Query('rule_id') ruleId?: string, @Query('limit') limit?: string) {
    if (ruleId && !RULE_ID_RE.test(ruleId)) throw new BadRequestException('rule_id must be a rule id (r_<ulid>)');
    const n = limit === undefined || limit === '' ? 100 : Number(limit);
    if (!Number.isInteger(n) || n < 1 || n > 1_000) throw new BadRequestException('limit must be an integer in [1, 1000]');
    return this.svc.history(tenantParam(tenantId), ruleId || undefined, n);
  }
}
