import { parseClientFrame } from './frames.js';

const opts = { windows: ['1m', '5m_s1m', '1h'] };
const p = (v: unknown) => parseClientFrame(typeof v === 'string' ? v : JSON.stringify(v), opts);
const sub = { type: 'subscribe', id: 's1', metric: 'count', window: '1m', types: ['order.created'] };

describe('parseClientFrame', () => {
  it('subscribe: defaults channel to aggregates', () => {
    expect(p(sub)).toEqual({ ok: true, frame: { ...sub, channel: 'aggregates' } });
    expect(p({ ...sub, channel: 'aggregates', max_hz: 1 })).toEqual({ ok: true, frame: { ...sub, channel: 'aggregates', max_hz: 1 } });
  });

  it('unsubscribe and ping', () => {
    expect(p({ type: 'unsubscribe', id: 's1' })).toEqual({ ok: true, frame: { type: 'unsubscribe', id: 's1' } });
    expect(p({ type: 'ping' })).toEqual({ ok: true, frame: { type: 'ping' } });
    expect(p({ type: 'ping', ts: 123 })).toEqual({ ok: true, frame: { type: 'ping', ts: 123 } });
  });

  it.each(['tenant', 'tenant_id', 'tenantId', 'tid'])('any "%s" field is forbidden, top level or nested, in every frame type', (f) => {
    expect(p({ ...sub, [f]: 'globex' })).toMatchObject({ ok: false, code: 'forbidden', sub: 's1' });
    expect(p({ type: 'ping', [f]: 'globex' })).toMatchObject({ ok: false, code: 'forbidden' });
    expect(p({ ...sub, nested: { deeper: { [f]: 'globex' } } })).toMatchObject({ ok: false, code: 'forbidden' });
    expect(p({ type: 'unknown', [f]: 'x' })).toMatchObject({ ok: false, code: 'forbidden' });
  });

  it.each([
    ['not JSON', '{', /not JSON/],
    ['array', [1], /JSON object/],
    ['null', 'null', /JSON object/],
    ['no type', { id: 's1' }, /missing frame type/],
    ['unknown type', { type: 'hack' }, /unknown frame type "hack"/],
    ['unknown field', { ...sub, extra: 1 }, /unknown field "extra"/],
    ['bad id', { ...sub, id: 'a b' }, /id must be/],
    ['id too long', { ...sub, id: 'x'.repeat(33) }, /id must be/],
    ['bad channel', { ...sub, channel: 'billing' }, /channel must be one of aggregates, alerts, usage/],
    ['bad metric', { ...sub, metric: 'p99' }, /metric must be one of/],
    ['bad window', { ...sub, window: '10s' }, /window must be one of 1m, 5m_s1m, 1h/],
    ['types missing', { ...sub, types: undefined }, /non-empty array/],
    ['types empty', { ...sub, types: [] }, /non-empty array/],
    ['types too many', { ...sub, types: Array.from({ length: 51 }, (_, i) => `t${i}`) }, /at most 50 types/],
    ['type not a string', { ...sub, types: [1] }, /every type/],
    ['type too long', { ...sub, types: ['x'.repeat(101)] }, /every type/],
    ['types duplicated', { ...sub, types: ['a', 'a'] }, /unique/],
    ['max_hz zero', { ...sub, max_hz: 0 }, /max_hz/],
    ['ping ts string', { type: 'ping', ts: 'now' }, /ts must be a number/],
    ['unsubscribe extra field', { type: 'unsubscribe', id: 's1', all: true }, /unknown field "all"/],
  ])('bad_request: %s', (_n, v, msg) => {
    const r = p(v);
    expect(r.ok).toBe(false);
    if (!r.ok) {
      expect(r.code).toBe('bad_request');
      expect(r.message).toMatch(msg);
    }
  });

  it('never throws on deep or weird input', () => {
    let deep: any = {};
    for (let i = 0; i < 1000; i++) deep = { a: deep };
    expect(() => p({ type: 'ping', x: deep })).not.toThrow();
    expect(p('"string"').ok).toBe(false);
  });
});

describe('step 7: alerts channel and top', () => {
  const opts = { windows: ['1m', '5m_s1m', '1h'] };
  const parse = (f: object) => parseClientFrame(JSON.stringify(f), opts);

  it('alerts: id (and max_hz) only, normalized to an empty spec', () => {
    expect(parse({ type: 'subscribe', id: 'a', channel: 'alerts', max_hz: 2 })).toEqual({ ok: true, frame: { type: 'subscribe', id: 'a', channel: 'alerts', metric: 'count', window: '', types: [], max_hz: 2 } });
    for (const k of ['metric', 'window', 'types', 'top']) {
      const r = parse({ type: 'subscribe', id: 'a', channel: 'alerts', [k]: k === 'top' ? 3 : k === 'types' ? ['x'] : '1m' });
      expect(r).toMatchObject({ ok: false, code: 'bad_request', message: `"${k}" is not used by the alerts channel` });
    }
  });

  it('usage (step 10): id (and max_hz) only, like alerts; a tenant field is still forbidden', () => {
    expect(parse({ type: 'subscribe', id: 'u', channel: 'usage' })).toEqual({ ok: true, frame: { type: 'subscribe', id: 'u', channel: 'usage', metric: 'count', window: '', types: [] } });
    expect(parse({ type: 'subscribe', id: 'u', channel: 'usage', window: '1m' })).toMatchObject({ ok: false, message: '"window" is not used by the usage channel' });
    expect(parse({ type: 'subscribe', id: 'u', channel: 'usage', tenant: 'other' })).toMatchObject({ ok: false, code: 'forbidden' });
    expect(parse({ type: 'subscribe', id: 'u', channel: 'billing' })).toMatchObject({ ok: false, message: /channel must be one of aggregates, alerts, usage/ });
  });

  it('top: types ["*"] with top 1-20; the two go together', () => {
    const base = { type: 'subscribe', id: 's', metric: 'count', window: '1m' };
    expect(parse({ ...base, types: ['*'], top: 8 })).toEqual({ ok: true, frame: { type: 'subscribe', id: 's', channel: 'aggregates', metric: 'count', window: '1m', types: ['*'], top: 8 } });
    expect(parse({ ...base, types: ['*'] })).toMatchObject({ ok: false, message: /top goes with types/ });
    expect(parse({ ...base, types: ['a'], top: 3 })).toMatchObject({ ok: false, message: /top goes with types/ });
    expect(parse({ ...base, types: ['*', 'a'], top: 3 })).toMatchObject({ ok: false, message: /only type of a top/ });
    for (const top of [0, 21, 2.5, '3']) expect(parse({ ...base, types: ['*'], top })).toMatchObject({ ok: false, message: /top must be an integer in \[1, 20\]/ });
    expect(parse({ ...base, types: ['__other__'] })).toMatchObject({ ok: false, message: /comes only with top/ });
    expect(parse({ ...base, types: ['__total__', 'a'] })).toMatchObject({ ok: true });
  });
});

describe('step 5 frames', () => {
  const opts = { windows: ['1m'] };
  const sub = (o: Record<string, unknown>) => JSON.stringify({ type: 'subscribe', id: 's1', metric: 'count', window: '1m', types: ['a'], ...o });
  it('subscribe with resume', () => {
    expect(parseClientFrame(sub({ resume: { session: 'AbC_d-1234567890123456', boot: 'a1b2c3d4e5f6', seq: 7 } }), opts)).toEqual({
      ok: true,
      frame: { type: 'subscribe', id: 's1', channel: 'aggregates', metric: 'count', window: '1m', types: ['a'], resume: { session: 'AbC_d-1234567890123456', boot: 'a1b2c3d4e5f6', seq: 7 } },
    });
    for (const resume of [{}, { session: 'x', boot: 'y' }, { session: 'x', boot: 'y', seq: -1 }, { session: 'x', boot: 'y', seq: 1.5 }, { session: 'x y', boot: 'y', seq: 1 }, { session: 'x', boot: 'y', seq: 1, extra: 1 }, 'x']) {
      expect(parseClientFrame(sub({ resume }), opts)).toMatchObject({ ok: false, code: 'bad_request', sub: 's1' });
    }
    expect(parseClientFrame(sub({ resume: { session: 'x', boot: 'y', seq: 1, tenant: 't' } }), opts)).toMatchObject({ ok: false, code: 'forbidden' });
  });
  it('resync request', () => {
    expect(parseClientFrame('{"type":"resync","sub":"s1"}', opts)).toEqual({ ok: true, frame: { type: 'resync', sub: 's1' } });
    expect(parseClientFrame('{"type":"resync"}', opts)).toMatchObject({ ok: false, code: 'bad_request' });
    expect(parseClientFrame('{"type":"resync","sub":"s1","x":1}', opts)).toMatchObject({ ok: false, code: 'bad_request', sub: 's1' });
  });
});
