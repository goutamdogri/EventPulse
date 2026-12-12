import { BadRequest, DEFAULT_LIMITS, list, parseAggregatesQuery, parseAlertState, parseEventId, parseEventsQuery, parseHistoryQuery, parseTime, parseTopTypesQuery, parseTypesQuery } from './range.js';
import { CursorCodec } from './cursor.js';

const T = (s: string) => Date.parse(s);

describe('time parsing', () => {
  it('needs a zone; offsets become UTC', () => {
    expect(parseTime('from', '2026-11-28T10:00:00Z')).toBe(T('2026-11-28T10:00:00Z'));
    expect(parseTime('from', '2026-11-28T15:30:00+05:30')).toBe(T('2026-11-28T10:00:00Z'));
    expect(parseTime('from', '2026-11-28T10:00:00.123Z')).toBe(T('2026-11-28T10:00:00.123Z'));
    for (const bad of ['2026-11-28T10:00:00', '2026-11-28', 'yesterday', '', undefined, '2026-13-40T10:00:00Z']) expect(() => parseTime('from', bad)).toThrow(BadRequest);
  });
});

describe('aggregates query', () => {
  const q = (o: Record<string, unknown>) => parseAggregatesQuery({ window: '1m', from: '2026-11-28T10:00:30Z', to: '2026-11-28T11:00:10Z', ...o });

  it('aligns from down and to up to the window slide, keeps what was asked', () => {
    const r = q({});
    expect([r.from, r.to]).toEqual([T('2026-11-28T10:00:00Z'), T('2026-11-28T11:01:00Z')]);
    expect(r.requested).toEqual({ from: T('2026-11-28T10:00:30Z'), to: T('2026-11-28T11:00:10Z') });
    const h = q({ window: '1h' });
    expect([h.from, h.to]).toEqual([T('2026-11-28T10:00:00Z'), T('2026-11-28T12:00:00Z')]);
    const s = q({ window: '5m' }); // the alias of 5m_s1m: slides by a minute
    expect([s.window.name, s.from, s.to]).toEqual(['5m_s1m', T('2026-11-28T10:00:00Z'), T('2026-11-28T11:01:00Z')]);
    expect(q({ from: '2026-11-28T10:00:00Z', to: '2026-11-28T11:00:00Z' }).to).toBe(T('2026-11-28T11:00:00Z')); // aligned stays
  });

  it('defaults: source processor, all types, not final-only; types repeatable and deduplicated', () => {
    expect(q({})).toMatchObject({ source: 'processor', types: [], finalOnly: false });
    expect(q({ type: ['b', 'a', 'b'] }).types).toEqual(['a', 'b']);
    expect(q({ type: 'a,b', final_only: 'true' })).toMatchObject({ types: ['a', 'b'], finalOnly: true });
  });

  it.each([
    [{ window: undefined }, /window is required/],
    [{ window: '2m' }, /window must be one of/],
    [{ from: '2026-11-28T12:00:00Z' }, /from must be before to/],
    [{ from: '2026-11-28T11:00:10Z' }, /from must be before to/],
    [{ from: '2026-11-25T00:00:00Z' }, /too wide for window 1m/],
    [{ source: 'sql' }, /source must be one of/],
    [{ source: 'mv', final_only: 'true' }, /only known for source=processor/],
    [{ final_only: 'maybe' }, /true or false/],
    [{ to: undefined }, /to is required/],
  ])('rejects %j', (o, msg) => {
    expect(() => q(o)).toThrow(BadRequest);
    expect(() => q(o)).toThrow(msg);
  });

  it('1h allows 90 days', () => {
    expect(() => q({ window: '1h', from: '2026-09-01T00:00:00Z', to: '2026-11-28T00:00:00Z' })).not.toThrow();
    expect(() => q({ window: '1h', from: '2026-08-01T00:00:00Z', to: '2026-11-28T00:00:00Z' })).toThrow(/too wide/);
  });
});

describe('top types, raw events, event id', () => {
  it('top types: minute alignment, limit <= 100', () => {
    const r = parseTopTypesQuery({ from: '2026-11-28T10:00:30Z', to: '2026-11-28T10:10:00Z' });
    expect([r.from, r.to, r.limit]).toEqual([T('2026-11-28T10:00:00Z'), T('2026-11-28T10:10:00Z'), 10]);
    expect(() => parseTopTypesQuery({ from: '2026-11-28T10:00:00Z', to: '2026-11-28T11:00:00Z', limit: '101' })).toThrow(/limit/);
  });

  it('raw: no alignment, at most 1 day, limit <= 1000; a cursor alone is enough', () => {
    expect(parseEventsQuery({ from: '2026-11-28T10:00:30.5Z', to: '2026-11-28T10:00:31Z' })).toMatchObject({ from: T('2026-11-28T10:00:30.5Z'), limit: 100 });
    expect(() => parseEventsQuery({ from: '2026-11-27T00:00:00Z', to: '2026-11-28T10:00:00Z' })).toThrow(/too wide for raw/);
    expect(() => parseEventsQuery({ from: '2026-11-28T10:00:00Z', to: '2026-11-28T11:00:00Z', limit: '1001' })).toThrow(/limit/);
    expect(parseEventsQuery({ cursor: 'abc' })).toMatchObject({ cursor: 'abc', hasRange: false });
  });

  it('event id must be a UUID (lower-cased)', () => {
    expect(parseEventId('A1B2C3D4-0000-4000-8000-000000000001')).toBe('a1b2c3d4-0000-4000-8000-000000000001');
    expect(() => parseEventId('1 OR 1=1')).toThrow(BadRequest);
  });

  it('type lists are bounded', () => {
    expect(() => list(Array.from({ length: 51 }, (_, i) => `t${i}`))).toThrow(/at most 50/);
  });
});

describe('cursor', () => {
  const c = new CursorCodec('a-secret-of-at-least-16');
  const state = { from: 1, to: 2, types: ['a'], afterTs: 3, afterId: '00000000-0000-4000-8000-000000000000' };

  it('round trips and is opaque (no readable field names in clear)', () => {
    const tok = c.encode(state);
    expect(c.decode(tok)).toEqual(state);
    expect(tok).not.toMatch(/afterTs|types/);
  });

  it('rejects tampering, another secret and garbage', () => {
    const tok = c.encode(state);
    const [p, s] = tok.split('.');
    const forged = Buffer.from(JSON.stringify({ v: 1, f: 0, t: 9e15, ty: [], ts: 0, id: 'x' })).toString('base64url');
    for (const bad of [`${forged}.${s}`, `${p}.${s.slice(0, -2)}AA`, `${p}`, `${p}.${s}.x`, 'garbage', new CursorCodec('another-secret-16chars').encode(state)]) {
      expect(() => c.decode(bad)).toThrow(BadRequest);
    }
  });

  it('needs a real secret', () => {
    expect(() => new CursorCodec('short')).toThrow(/16/);
  });
});

describe('Stage 9: max_points, /v1/types, /v1/alerts/history', () => {
  const day = (n: number) => new Date(Date.parse('2026-11-01T00:00:00Z') + n * 86_400_000).toISOString();
  const err = (f: () => unknown) => {
    try {
      f();
    } catch (e) {
      return e as BadRequest;
    }
    throw new Error('no error');
  };

  it('max_points: windows x types over QUERY_MAX_POINTS is a 400 with the finest coarser window that fits', () => {
    // 2 days of 1m = 2880 windows: 6 types fit (17280), 7 do not (20160) -> 1h (48 x 7 = 336)
    expect(() => parseAggregatesQuery({ window: '1m', from: day(0), to: day(2), type: 'a,b,c,d,e,f' })).not.toThrow();
    const e = err(() => parseAggregatesQuery({ window: '1m', from: day(0), to: day(2), type: 'a,b,c,d,e,f,g' }));
    expect(e).toBeInstanceOf(BadRequest);
    expect(e.extra).toEqual({ reason: 'too_many_points', points: 20160, max_points: 20000, suggested_window: '1h' });
    // no type filter counts as one type
    expect(() => parseAggregatesQuery({ window: '1m', from: day(0), to: day(2) })).not.toThrow();
    // 7 days of 5m_s1m (slide 1m) x 3 types: too many; 1h fits
    expect(err(() => parseAggregatesQuery({ window: '5m_s1m', from: day(0), to: day(7), type: 'a,b,c' })).extra!.suggested_window).toBe('1h');
    // nothing coarser fits: null
    const tight = { ...DEFAULT_LIMITS, maxPoints: 100 };
    expect(err(() => parseAggregatesQuery({ window: '1h', from: day(0), to: day(30), type: 'a' }, tight)).extra!.suggested_window).toBeNull();
  });

  it('/v1/types: window default 1m, its widest range, aligned; limit 1-1000 (200)', () => {
    const r = parseTypesQuery({ from: '2026-11-28T10:00:30Z', to: '2026-11-28T11:00:10Z' });
    expect([r.window.name, r.from, r.to, r.limit]).toEqual(['1m', T('2026-11-28T10:00:00Z'), T('2026-11-28T11:01:00Z'), 200]);
    expect(() => parseTypesQuery({ from: day(0), to: day(3) })).toThrow(/range too wide for window 1m/);
    expect(parseTypesQuery({ window: '1h', from: day(0), to: day(30) }).window.name).toBe('1h');
    expect(() => parseTypesQuery({ from: day(0), to: day(1), limit: '1001' })).toThrow(/limit/);
    expect(() => parseTypesQuery({ window: '10s', from: day(0), to: day(1) })).toThrow(/window must be one of/);
  });

  it('/v1/alerts/history: range required and <= 30 days, rule_id shape, limit 1-500 (100)', () => {
    expect(parseHistoryQuery({ from: day(0), to: day(30) })).toEqual({ from: T(day(0)), to: T(day(30)), ruleId: undefined, limit: 100, cursor: undefined });
    expect(() => parseHistoryQuery({ to: day(1) })).toThrow(/from is required/);
    expect(() => parseHistoryQuery({ from: day(0), to: day(31) })).toThrow(/at most 30 days/);
    expect(() => parseHistoryQuery({ from: day(0), to: day(1), rule_id: 'r_bad' })).toThrow(/rule_id/);
    expect(parseHistoryQuery({ from: day(0), to: day(1), rule_id: 'r_01J9ZQ4Y3K8V7W6X5T4S3R2P1N', limit: '500' })).toMatchObject({ ruleId: 'r_01J9ZQ4Y3K8V7W6X5T4S3R2P1N', limit: 500 });
    expect(() => parseHistoryQuery({ from: day(0), to: day(1), limit: '501' })).toThrow(/limit/);
    expect(parseAlertState(undefined)).toBeUndefined();
    expect(parseAlertState('FIRING')).toBe('FIRING');
    expect(() => parseAlertState('firing')).toThrow(/state must be one of/);
  });

  it('cursor objects: round trip under their kind; another kind, a changed byte or another secret is invalid', () => {
    const c = new CursorCodec('0123456789abcdef0123');
    const t = c.encodeObject('alert_history', { f: 1, t: 2, r: null, a: { seq: 3 } });
    expect(c.decodeObject('alert_history', t)).toEqual({ f: 1, t: 2, r: null, a: { seq: 3 } });
    expect(() => c.decodeObject('other', t)).toThrow(/invalid cursor/);
    expect(() => c.decodeObject('alert_history', `x${t}`)).toThrow(/invalid cursor/);
    expect(() => new CursorCodec('another-secret-xyz').decodeObject('alert_history', t)).toThrow(/invalid cursor/);
  });
});

