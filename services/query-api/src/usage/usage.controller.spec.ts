import { BadRequestException, ServiceUnavailableException } from '@nestjs/common';
import type { Redis } from '@eventpulse/redis';
import { tenantUsage } from './usage.controller.js';

const NOW = Date.parse('2026-12-13T10:00:00Z');

function fakeRedis(store: Record<string, Record<string, string>>, fail = false): Redis {
  return {
    pipeline() {
      const keys: string[] = [];
      const p = {
        hgetall(k: string) {
          keys.push(k);
          return p;
        },
        async exec() {
          if (fail) throw new Error('connection refused');
          return keys.map((k) => [null, store[k] ?? {}]);
        },
      };
      return p;
    },
  } as unknown as Redis;
}

describe('GET /v1/usage', () => {
  it('reads only the tenant of the key, days in range, fields renamed', async () => {
    const redis = fakeRedis({ 'usage:{acme}:20261213': { allowed: '10', denied: '3', payload: '1' }, 'usage:{other}:20261213': { allowed: '99' } });
    const r = await tenantUsage(redis, 'acme', '2026-12-12', '2026-12-13', NOW);
    expect(r.days).toEqual([
      { date: '2026-12-12', accepted: 0, rate_limited: 0, payload_rejected: 0 },
      { date: '2026-12-13', accepted: 10, rate_limited: 3, payload_rejected: 1 },
    ]);
    expect(r.totals).toEqual({ accepted: 10, rate_limited: 3, payload_rejected: 1 });
  });

  it('defaults to the last 7 days; bad ranges are 400; Redis down is 503', async () => {
    expect((await tenantUsage(fakeRedis({}), 'acme', undefined, undefined, NOW)).days).toHaveLength(7);
    await expect(tenantUsage(fakeRedis({}), 'acme', '2026-13-01', undefined, NOW)).rejects.toBeInstanceOf(BadRequestException);
    await expect(tenantUsage(fakeRedis({}), 'acme', '2026-12-13', '2026-12-01', NOW)).rejects.toBeInstanceOf(BadRequestException);
    await expect(tenantUsage(fakeRedis({}, true), 'acme', undefined, undefined, NOW)).rejects.toBeInstanceOf(ServiceUnavailableException);
  });
});
