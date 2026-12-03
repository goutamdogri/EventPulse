import { DEFAULT_FROM_MS, DEFAULT_TO_MS, generateEvents, toRawRow } from './fixtures.js';

describe('generateEvents', () => {
  it('is deterministic for a seed and different across seeds', () => {
    const a = generateEvents({ tenant: 't', n: 200, seed: 7 });
    expect(generateEvents({ tenant: 't', n: 200, seed: 7 })).toEqual(a);
    expect(generateEvents({ tenant: 't', n: 200, seed: 8 })).not.toEqual(a);
  });

  it('ids are unique UUIDs; times inside the range; values are multiples of 0.25 or absent', () => {
    const es = generateEvents({ tenant: 't', n: 2000, seed: 1 });
    expect(new Set(es.map((e) => e.eventId)).size).toBe(2000);
    for (const e of es) {
      expect(e.eventId).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
      expect(e.occurredAtMs).toBeGreaterThanOrEqual(DEFAULT_FROM_MS);
      expect(e.occurredAtMs).toBeLessThan(DEFAULT_TO_MS);
      const v = e.payload.value;
      if (typeof v === 'number') expect(Number.isInteger(v * 4)).toBe(true);
    }
    const noValue = es.filter((e) => typeof e.payload.value !== 'number').length;
    expect(noValue).toBeGreaterThan(150);
    expect(noValue).toBeLessThan(450);
  });

  it('crosses UTC midnight and maps to raw rows like the sink', () => {
    const es = generateEvents({ tenant: 't', n: 500, seed: 3 });
    expect(new Set(es.map((e) => new Date(e.occurredAtMs).getUTCDate())).size).toBe(2);
    const withString = es.find((e) => e.payload.value === 'n/a')!;
    expect(toRawRow(withString)).toMatchObject({ value: 0, has_value: 0 });
  });
});
