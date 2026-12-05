import { isExpired, parseBound, partitionName, periodNext, periodOfName, periodStart, periodsBetween } from './periods.js';

const T = (s: string) => Date.parse(s);

describe('period arithmetic (UTC)', () => {
  it('starts and ends of days and months, across year ends and leap years', () => {
    expect(periodStart('month', T('2026-12-31T23:59:59.999Z'))).toBe(T('2026-12-01T00:00:00Z'));
    expect(periodNext('month', T('2026-12-01T00:00:00Z'))).toBe(T('2027-01-01T00:00:00Z'));
    expect(periodNext('month', T('2028-01-01T00:00:00Z'))).toBe(T('2028-02-01T00:00:00Z'));
    expect(periodNext('day', T('2028-02-28T00:00:00Z'))).toBe(T('2028-02-29T00:00:00Z')); // leap year
    expect(periodNext('day', T('2027-02-28T00:00:00Z'))).toBe(T('2027-03-01T00:00:00Z'));
    expect(periodStart('day', T('2026-03-29T01:30:00Z'))).toBe(T('2026-03-29T00:00:00Z')); // a European DST night: no effect in UTC
  });

  it('names match the SQL helpers (ep_partition_name) and parse back', () => {
    expect(partitionName('outbox', 'day', T('2026-12-05T00:00:00Z'))).toBe('outbox_p20261205');
    expect(partitionName('dlq_meta', 'month', T('2027-01-01T00:00:00Z'))).toBe('dlq_meta_p202701');
    expect(periodOfName('dlq_meta', 'month', 'dlq_meta_p202701')).toEqual({ lo: T('2027-01-01T00:00:00Z'), hi: T('2027-02-01T00:00:00Z') });
    expect(periodOfName('outbox', 'day', 'outbox_p20260229')).toBeNull(); // not a date
    expect(periodOfName('outbox', 'day', 'outbox_legacy')).toBeNull();
    expect(periodOfName('action_log', 'month', 'dlq_meta_p202701')).toBeNull(); // another table's
    expect(periodOfName('outbox', 'month', 'outbox_p20261205')).toBeNull(); // the other granularity
  });

  it('periodsBetween covers both ends', () => {
    const p = periodsBetween('t', 'month', T('2026-11-15T00:00:00Z'), T('2027-02-01T00:00:00Z'));
    expect(p.map((x) => x.name)).toEqual(['t_p202611', 't_p202612', 't_p202701', 't_p202702']);
  });

  it('expiry: whole partitions only (the newest possible row older than the retention)', () => {
    const hi = T('2026-12-01T00:00:00Z'); // the November partition
    const day = 86_400_000;
    expect(isExpired(hi, hi + 89 * day, 90 * day)).toBe(false);
    expect(isExpired(hi, hi + 90 * day, 90 * day)).toBe(true);
  });

  it('parseBound reads pg_get_expr output, with or without minutes in the offset', () => {
    expect(parseBound("FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00')")).toEqual({ lo: T('2026-12-01T00:00:00Z'), hi: T('2027-01-01T00:00:00Z') });
    expect(parseBound("FOR VALUES FROM ('2026-12-01 05:30:00+05:30') TO ('2027-01-01 05:30:00+05:30')")).toEqual({ lo: T('2026-12-01T00:00:00Z'), hi: T('2027-01-01T00:00:00Z') });
    expect(parseBound('DEFAULT')).toBeNull();
  });
});
