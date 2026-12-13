// Stage 9 step 10.2 (S9-F10): a tenant's daily ingest usage, for the dashboard's noisy-tenant scene.
//
//   GET /v1/usage[?from=YYYY-MM-DD&to=YYYY-MM-DD]   accepted / rate limited / payload rejected per UTC day
//
// The tenant-scoped twin of admin-api's GET /v1/admin/tenants/:tenant/usage: the same shared module (packages/ratelimit
// usageRange + readUsage over usage:{tenant}:<yyyymmdd>, written by ingest-api every 100 ms) on the main Redis
// connection the alert reads already hold. The tenant comes only from the API key. The per-second live view is the
// gateway's `usage` channel.
import { BadRequestException, Controller, Get, Query, ServiceUnavailableException, UseGuards } from '@nestjs/common';
import { UsageRangeError, readUsage, usageRange } from '@eventpulse/ratelimit';
import type { UsageReport } from '@eventpulse/ratelimit';
import type { Redis } from '@eventpulse/redis';
import { AlertReads } from '../alerts/alerts.controller.js';
import { ApiKeyGuard, TenantId } from '../common/auth.guard.js';

/** The answer of GET /v1/usage, `allowed` renamed `accepted` like the gateway's usage frames. */
export async function tenantUsage(redis: Redis, tenant: string, from?: string, to?: string, now = Date.now()) {
  let range;
  try {
    range = usageRange(from, to, now);
  } catch (e) {
    if (e instanceof UsageRangeError) throw new BadRequestException(e.message);
    throw e;
  }
  let r: UsageReport;
  try {
    r = await readUsage(redis, tenant, range);
  } catch (e) {
    throw new ServiceUnavailableException({ statusCode: 503, error: 'Service Unavailable', message: `usage store unavailable: ${(e as Error).message}`, reason: 'usage_store_unavailable' });
  }
  const row = (c: { allowed: number; denied: number; payload: number }) => ({ accepted: c.allowed, rate_limited: c.denied, payload_rejected: c.payload });
  return { from: r.from, to: r.to, days: r.days.map((d) => ({ date: d.date, ...row(d) })), totals: row(r.totals) };
}

@Controller('v1')
@UseGuards(ApiKeyGuard)
export class UsageController {
  constructor(private readonly reads: AlertReads) {}

  @Get('usage')
  usage(@TenantId() tenant: string, @Query('from') from?: string, @Query('to') to?: string) {
    return tenantUsage(this.reads.redis as unknown as Redis, tenant, from, to);
  }
}
