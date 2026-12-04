import { MemoryLimiter } from '@eventpulse/ratelimit';
import { ActionLimiter } from './action-limiter.js';
import { actionKey, planActions, stormKey } from './actions.js';
import type { TenantTransition } from './evaluator.js';

const T0 = Date.UTC(2026, 11, 4, 10, 0);
const tr = (tenant: string, i: number, transition: TenantTransition['transition'] = 'FIRING'): TenantTransition => ({
  rule_id: `r_${String(i).padStart(26, '0')}`, alert_id: `r_${i}:${T0}`, transition, seq: transition === 'FIRING' ? 2 : transition === 'RESOLVED' ? 3 : 1,
  window_start: T0, window_end: T0 + 60_000, value: 150, threshold: 100, action: transition === 'FIRING' || transition === 'RESOLVED',
  tenant_id: tenant, endpoint_id: 'e_ENDPOINT', severity: 'critical', rule_version: 1,
});

/** The real limiter algorithm in memory + a fake tenant_limits table. */
function limiter(rates: Record<string, number>, clock = { t: T0 }) {
  const pool = { query: async (_sql: string, [t]: unknown[]) => ({ rows: rates[t as string] === undefined ? [] : [{ action_rate_per_min: rates[t as string] }] }) };
  return new ActionLimiter(new MemoryLimiter('token', { clock: { now: () => clock.t } }), pool as any, 60_000, () => clock.t);
}

describe('actions (S5-F8, 9a)', () => {
  it('FIRING / RESOLVED become actions keyed rule_id:alert_id:transition; PENDING / PENDING_CANCELLED do not', async () => {
    const p = await planActions([tr('t', 1, 'PENDING'), tr('t', 1, 'FIRING'), tr('t', 1, 'RESOLVED'), tr('t', 2, 'PENDING_CANCELLED')], async () => true, T0);
    expect(p.map((a) => a.record.transition)).toEqual(['FIRING', 'RESOLVED']);
    expect(p[0].record).toMatchObject({ idempotency_key: actionKey(tr('t', 1)), kind: 'alert', endpoint_id: 'e_ENDPOINT', severity: 'critical', seq: 2, window: { start: T0, end: T0 + 60_000 }, value: 150, threshold: 100 });
    expect(p[0].record.action_id).toMatch(/^a_[0-9A-HJKMNP-TV-Z]{26}$/);
    expect(p.every((a) => a.status === 'pending')).toBe(true);
  });

  it('alert storm: 1000 rules of one tenant FIRING in one window -> burst pending, the rest suppressed, one storm summary; another tenant unaffected', async () => {
    const l = limiter({ storm: 60, calm: 60 });
    const ts = [...Array.from({ length: 1000 }, (_, i) => tr('storm', i)), tr('calm', 5000), tr('calm', 5001)];
    const p = await planActions(ts, (t) => l.allow(t), T0);
    const of = (tenant: string, status: string) => p.filter((a) => a.record.tenant_id === tenant && a.record.kind === 'alert' && a.status === status).length;
    expect(of('storm', 'pending')).toBe(60); // burst = one minute of action_rate_per_min
    expect(of('storm', 'suppressed')).toBe(940);
    const storms = p.filter((a) => a.record.kind === 'storm');
    expect(storms).toHaveLength(1);
    expect(storms[0].record).toMatchObject({ tenant_id: 'storm', transition: 'STORM', idempotency_key: stormKey('storm', T0 + 60_000), suppressed: 940 });
    expect(storms[0].status).toBe('pending');
    expect(of('calm', 'pending')).toBe(2);
    expect(of('calm', 'suppressed')).toBe(0);
  });

  it('one storm summary per tenant per minute, even when one tick covers several minutes', async () => {
    const late = (i: number, minutes: number): TenantTransition => ({ ...tr('s', i), window_start: T0 + minutes * 60_000, window_end: T0 + (minutes + 1) * 60_000 });
    const p = await planActions([late(1, 0), late(2, 0), late(3, 4), late(4, 4), late(5, 9)], async () => false, T0);
    expect(p.filter((a) => a.record.kind === 'storm').map((a) => a.record.suppressed)).toEqual([2, 2, 1]);
  });

  it('the storm key names the window_end minute (event time): a replay names the same one', () => {
    expect(stormKey('t', T0 + 60_000)).toBe(`storm:t:${(T0 + 60_000) / 60_000}`);
    expect(stormKey('t', T0 + 119_999)).toBe(stormKey('t', T0 + 60_000));
  });

  it('action rate per tenant from tenant_limits (default 60/min), refilling at rate/60 per second', async () => {
    const clock = { t: T0 };
    const l = limiter({ slow: 6 }, clock);
    expect(await l.rateOf('slow')).toBe(6);
    expect(await l.rateOf('nobody')).toBe(60);
    const allowed = async (n: number) => {
      let a = 0;
      for (let i = 0; i < n; i++) if (await l.allow('slow')) a++;
      return a;
    };
    expect(await allowed(10)).toBe(6);
    clock.t += 10_000; // 6/min = 0.1/s -> 1 token per 10 s
    expect(await allowed(10)).toBe(1);
  });
});
