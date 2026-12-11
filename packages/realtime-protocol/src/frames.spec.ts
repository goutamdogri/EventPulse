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
    ['bad channel', { ...sub, channel: 'alerts' }, /channel must be one of aggregates/],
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
