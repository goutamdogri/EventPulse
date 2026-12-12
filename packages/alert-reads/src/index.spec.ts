import type { RedisReader, TenantReader } from './index.js';
import { InvalidAlertQueryError, UnknownTenantError, alertHistory, listAlerts, listRules } from './index.js';

function fakeDb(o: { tenant?: boolean; rules?: any[]; alerts?: any[]; transitions?: any[]; ruleRows?: any[] } = {}) {
  const calls: { sql: string; params: unknown[]; route: string }[] = [];
  const db: TenantReader = {
    async read(_t, sql, params, opts) {
      calls.push({ sql, params, route: opts.route });
      const rows =
        opts.route === 'alerts.tenant_exists' ? (o.tenant === false ? [] : [{ '?column?': 1 }])
        : opts.route === 'alerts.rules' ? (o.rules ?? [])
        : opts.route === 'alerts.current' ? (o.alerts ?? [])
        : opts.route === 'alerts.transitions' ? (o.transitions ?? [])
        : opts.route === 'rules.summary' ? (o.ruleRows ?? [])
        : [];
      return { rows, rowCount: rows.length };
    },
  };
  return { db, calls };
}
const redis = (hashes: Record<string, Record<string, string>>, fail = false): RedisReader => ({
  pipeline() {
    const keys: string[] = [];
    return {
      hgetall: (k: string) => keys.push(k),
      exec: async () => {
        if (fail) throw new Error('down');
        return keys.map((k) => [null, hashes[k] ?? {}] as [null, unknown]);
      },
    };
  },
});
const RULES = [
  { rule_id: 'r_a', enabled: true, name: 'A', severity: 'critical' },
  { rule_id: 'r_b', enabled: true, name: 'B', severity: 'warning' },
  { rule_id: 'r_c', enabled: false, name: 'C', severity: 'warning' },
];

describe('listAlerts', () => {
  it('mirror first, Postgres for the rules it misses, OK for a rule that never left OK; counts; state filter', async () => {
    const { db, calls } = fakeDb({ rules: RULES, alerts: [{ rule_id: 'r_b', state: 'PENDING', alert_id: 'x', transition_seq: 1, breach_streak: 1, clear_streak: 0, last_window_start: new Date(0), cooldown_until: null }] });
    const r = await listAlerts(db, redis({ 'alert:{acme}:r_a': { state: 'FIRING', alert_id: 'r_a:1', seq: '2', breach_streak: '3', clear_streak: '0', last_window_start: '60000', cooldown_until: '' } }), 'acme');
    expect(r.alerts.map((a) => [a.rule_id, a.state, a.source])).toEqual([['r_a', 'FIRING', 'redis'], ['r_b', 'PENDING', 'postgres'], ['r_c', 'OK', 'none']]);
    expect(r.alerts[0]).toMatchObject({ transition_seq: 2, last_window_start: '1970-01-01T00:01:00.000Z', cooldown_until: null });
    expect(r.counts).toEqual({ OK: 1, PENDING: 1, FIRING: 1, RESOLVED: 0 });
    expect(calls.find((c) => c.route === 'alerts.current')!.params).toEqual([['r_b', 'r_c']]);
    // without Redis: r_b from Postgres (PENDING), r_a and r_c never left OK
    expect((await listAlerts(db, null, 'acme', 'OK')).alerts.map((a) => a.rule_id)).toEqual(['r_a', 'r_c']);
  });

  it('Redis down or absent: Postgres for every rule', async () => {
    const { db, calls } = fakeDb({ rules: RULES });
    const r = await listAlerts(db, redis({}, true), 'acme');
    expect(r.alerts.every((a) => a.source === 'none')).toBe(true);
    expect(calls.find((c) => c.route === 'alerts.current')!.params).toEqual([['r_a', 'r_b', 'r_c']]);
  });

  it('unknown tenant and a bad state are errors of their own', async () => {
    await expect(listAlerts(fakeDb({ tenant: false }).db, null, 'nope')).rejects.toBeInstanceOf(UnknownTenantError);
    await expect(listAlerts(fakeDb().db, null, 'acme', 'BAD')).rejects.toBeInstanceOf(InvalidAlertQueryError);
  });
});

describe('alertHistory', () => {
  const row = (i: number) => ({ rule_id: 'r_a', alert_id: `r_a:${i}`, seq: 1, transition: 'PENDING', window_start: new Date(i * 60_000), window_end: new Date((i + 1) * 60_000), value: '12.5', threshold: 10, reason: null, created_at: new Date(i * 60_000 + 1) });

  it('range written plainly (partition pruning), keyset on the primary key, limit + 1 for `next`', async () => {
    const { db, calls } = fakeDb({ transitions: [row(9), row(8), row(7)] });
    const r = await alertHistory(db, 'acme', { ruleId: 'r_a', from: 0, to: 600_000, limit: 2, after: { window_start: '1970-01-01T00:10:00.000Z', rule_id: 'r_z', alert_id: 'a', seq: 3 } });
    const q = calls.find((c) => c.route === 'alerts.transitions')!;
    expect(q.sql).toMatch(/window_start >= \$3 AND window_start < \$4/);
    expect(q.sql).toMatch(/\(window_start, rule_id, alert_id, seq\) < \(\$5::timestamptz, \$6, \$7, \$8::int\)/);
    expect(q.sql).toMatch(/ORDER BY window_start DESC, rule_id DESC, alert_id DESC, seq DESC LIMIT \$9/);
    expect(q.params).toEqual(['acme', 'r_a', new Date(0), new Date(600_000), '1970-01-01T00:10:00.000Z', 'r_z', 'a', 3, 3]);
    expect(r.transitions).toHaveLength(2);
    expect(r.transitions[0]).toMatchObject({ value: 12.5, threshold: 10, window_start: '1970-01-01T00:09:00.000Z' });
    expect(r.next).toEqual({ window_start: '1970-01-01T00:08:00.000Z', rule_id: 'r_a', alert_id: 'r_a:8', seq: 1 });
  });

  it('no range and no rule (admin-api): tenant only; the last page has no next', async () => {
    const { db, calls } = fakeDb({ transitions: [row(1)] });
    const r = await alertHistory(db, 'acme', { limit: 100 });
    expect(calls.find((c) => c.route === 'alerts.transitions')!.params).toEqual(['acme', 101]);
    expect(r.next).toBeNull();
  });
});

describe('listRules', () => {
  it('labels from the definition', async () => {
    const { db } = fakeDb({ ruleRows: [{ rule_id: 'r_a', enabled: true, version: '3', updated_at: new Date(0), definition: { name: 'orders', metric: 'count', event_type: 'order.created', window: '1m', condition: { op: '>', value: 100, clear_value: 80 }, for_windows: 2, clear_windows: 1, severity: 'critical' } }] });
    expect(await listRules(db, 'acme')).toEqual([{ rule_id: 'r_a', name: 'orders', description: null, enabled: true, severity: 'critical', event_type: 'order.created', metric: 'count', window: '1m', op: '>', threshold: 100, clear_value: 80, for_windows: 2, clear_windows: 1, version: 3, updated_at: '1970-01-01T00:00:00.000Z' }]);
  });
});
