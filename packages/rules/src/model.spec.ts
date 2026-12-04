import { ENDPOINT_ID_RE, RULE_ID_RE, newEndpointId, newRuleId, ulid } from './id.js';
import { parseRule } from './model.js';

const E = 'e_01JDX2Y3Z4A5B6C7D8E9F0GHJK';
const base = {
  name: 'orders failing',
  metric: 'count',
  event_type: 'order.failed',
  window: '1m',
  condition: { op: '>', value: 100 },
  action: { type: 'webhook', endpoint_id: E },
};

describe('ulid ids', () => {
  it('26 Crockford chars, time first, sortable by time', () => {
    const a = ulid(1_700_000_000_000, Buffer.alloc(10, 0));
    const b = ulid(1_700_000_000_001, Buffer.alloc(10, 0));
    expect(a).toMatch(/^[0-9A-HJKMNP-TV-Z]{26}$/);
    expect(a < b).toBe(true);
    expect(ulid(0, Buffer.alloc(10, 0xff))).toBe('0000000000ZZZZZZZZZZZZZZZZ');
  });
  it('prefixed ids match the database patterns', () => {
    expect(newRuleId()).toMatch(RULE_ID_RE);
    expect(newEndpointId()).toMatch(ENDPOINT_ID_RE);
    expect(new Set(Array.from({ length: 1000 }, newRuleId)).size).toBe(1000);
  });
});

describe('parseRule', () => {
  it('fills the defaults (no hysteresis, 1 window, no cooldown, warning)', () => {
    expect(parseRule(base)).toEqual({
      ok: true,
      rule: { ...base, condition: { op: '>', value: 100, clear_value: 100 }, for_windows: 1, clear_windows: 1, cooldown_s: 0, severity: 'warning' },
    });
  });

  it('keeps the PRD example as given', () => {
    const r = parseRule({ ...base, condition: { op: '>', value: 100, clear_value: 80 }, for_windows: 2, cooldown_s: 300, severity: 'critical', description: 'x' });
    expect(r.ok && r.rule).toMatchObject({ for_windows: 2, cooldown_s: 300, severity: 'critical', description: 'x', condition: { clear_value: 80 } });
  });

  it('absent: count only, no value', () => {
    expect(parseRule({ ...base, condition: { op: 'absent' } })).toMatchObject({ ok: true, rule: { condition: { op: 'absent' } } });
    expect(parseRule({ ...base, metric: 'sum', condition: { op: 'absent' } })).toMatchObject({ ok: false, errors: [{ path: 'metric' }] });
    expect(parseRule({ ...base, condition: { op: 'absent', value: 1 } })).toMatchObject({ ok: false, errors: [{ path: 'condition.value' }] });
  });

  it('rate of change: percent > 0, hysteresis on the safe side', () => {
    expect(parseRule({ ...base, metric: 'avg', condition: { op: 'rate_of_change_pct_gt', value: 50, clear_value: 20 } }).ok).toBe(true);
    expect(parseRule({ ...base, condition: { op: 'rate_of_change_pct_gt', value: 0 } })).toMatchObject({ ok: false, errors: [{ path: 'condition.value' }] });
    // Rate ops are magnitudes: a fall of more than 30 % clears once the fall is 10 % or less (step 8a).
    expect(parseRule({ ...base, condition: { op: 'rate_of_change_pct_lt', value: 30, clear_value: 10 } }).ok).toBe(true);
    expect(parseRule({ ...base, condition: { op: 'rate_of_change_pct_lt', value: 30, clear_value: 50 } })).toMatchObject({ ok: false, errors: [{ path: 'condition.clear_value' }] });
  });

  it.each([
    ['> with clear above value', { condition: { op: '>', value: 100, clear_value: 120 } }, 'condition.clear_value'],
    ['< with clear below value', { condition: { op: '<', value: 10, clear_value: 5 } }, 'condition.clear_value'],
    ['unknown top-level key', { thresold: 1 }, 'thresold'],
    ['unknown condition key', { condition: { op: '>', value: 1, for: 2 } }, 'condition.for'],
    ['unknown action key', { action: { type: 'webhook', endpoint_id: E, url: 'x' } }, 'action.url'],
    ['bad metric', { metric: 'p99' }, 'metric'],
    ['bad window', { window: '5m' }, 'window'],
    ['bad op', { condition: { op: '!=', value: 1 } }, 'condition.op'],
    ['value not finite', { condition: { op: '>', value: Number.POSITIVE_INFINITY } }, 'condition.value'],
    ['value a string', { condition: { op: '>', value: '5' } }, 'condition.value'],
    ['event type with a space', { event_type: 'a b' }, 'event_type'],
    ['for_windows 0', { for_windows: 0 }, 'for_windows'],
    ['for_windows 61', { for_windows: 61 }, 'for_windows'],
    ['clear_windows 1.5', { clear_windows: 1.5 }, 'clear_windows'],
    ['cooldown negative', { cooldown_s: -1 }, 'cooldown_s'],
    ['cooldown > 1 day', { cooldown_s: 86_401 }, 'cooldown_s'],
    ['empty name', { name: '  ' }, 'name'],
    ['bad endpoint id', { action: { type: 'webhook', endpoint_id: 'e_9' } }, 'action.endpoint_id'],
    ['bad action type', { action: { type: 'email', endpoint_id: E } }, 'action.type'],
    ['bad severity', { severity: 'info' }, 'severity'],
  ])('%s -> error at %s', (_n, patch, path) => {
    const r = parseRule({ ...base, ...patch });
    expect(r.ok).toBe(false);
    expect(!r.ok && r.errors.map((e) => e.path)).toContain(path);
  });

  it('reports every error at once, never throws', () => {
    const r = parseRule({ metric: 'x', window: 'y', condition: 3, action: null });
    expect(r.ok).toBe(false);
    expect(!r.ok && r.errors.map((e) => e.path).sort()).toEqual(['action', 'condition', 'event_type', 'metric', 'name', 'window']);
    for (const bad of [null, 1, 'x', [], undefined]) expect(parseRule(bad).ok).toBe(false);
  });

  it('a normalized rule parses to itself (what is stored can be read back)', () => {
    const r = parseRule({ ...base, condition: { op: '<=', value: 3, clear_value: 5 }, for_windows: 3 });
    expect(r.ok).toBe(true);
    if (r.ok) expect(parseRule(JSON.parse(JSON.stringify(r.rule)))).toEqual(r);
  });
});
