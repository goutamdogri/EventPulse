// S5-F7 (step 8b): what each of a tenant's rules is doing right now, and the alert history.
//
// Stage 9 (S9-F7): the reads live in packages/alert-reads, shared with query-api's /v1/alerts so the two never drift
// (the rule engine's Redis mirror alert:{tenant}:{rule_id} first, Postgres `alerts` on the tenant's shard when it
// misses; admin-api never writes the mirror). This service maps their errors to HTTP.
import { ALERT_STATES, InvalidAlertQueryError, UnknownTenantError, alertHistory, listAlerts } from '@eventpulse/alert-reads';
import type { AlertStateName, AlertView } from '@eventpulse/alert-reads';
import { TENANT_DB } from '../common/reads.js';
import type { TenantDb } from '@eventpulse/shard-router';
import { BadRequestException, Inject, Injectable, NotFoundException } from '@nestjs/common';
import type { Redis } from 'ioredis';
import { USAGE_REDIS } from '../usage/usage.service.js';

export { ALERT_STATES };
export type { AlertStateName, AlertView };

function http(e: unknown): never {
  if (e instanceof UnknownTenantError) throw new NotFoundException(e.message);
  if (e instanceof InvalidAlertQueryError) throw new BadRequestException(e.message);
  throw e;
}

@Injectable()
export class AlertsService {
  constructor(
    @Inject(TENANT_DB) private readonly db: TenantDb,
    @Inject(USAGE_REDIS) private readonly redis: Redis,
  ) {}

  /** Every (not deleted) rule of the tenant with its alert state; `state` filters. */
  async list(tenantId: string, state?: string): Promise<{ tenant: string; counts: Record<AlertStateName, number>; alerts: AlertView[] }> {
    const r = await listAlerts(this.db, this.redis, tenantId, state).catch(http);
    return { tenant: tenantId, ...r };
  }

  /** alert_transitions of the tenant, newest first; optionally one rule. */
  async history(tenantId: string, ruleId: string | undefined, limit: number) {
    const r = await alertHistory(this.db, tenantId, { ruleId, limit }).catch(http);
    return { tenant: tenantId, transitions: r.transitions };
  }
}
