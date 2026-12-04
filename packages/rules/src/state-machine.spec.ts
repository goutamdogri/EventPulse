import fc from 'fast-check';
import { evaluate } from './condition.js';
import { EMPTY_TOTALS, combine, metricValue } from './metric.js';
import type { WindowTotals } from './metric.js';
import type { RuleCondition } from './model.js';
import { disable, initialState, run, step } from './state-machine.js';
import type { AlertState, EvalRule, Transition, WindowInput } from './state-machine.js';

const MIN = 60_000;
const T0 = Date.UTC(2026, 11, 4, 10, 0);

const rule = (over: Partial<EvalRule> = {}): EvalRule => ({
  rule_id: 'r_1',
  metric: 'count',
  condition: { op: '>', value: 100, clear_value: 100 },
  for_windows: 1,
  clear_windows: 1,
  cooldown_s: 0,
  ...over,
});

/** count-only totals */
const cnt = (n: number): WindowTotals => ({ ...EMPTY_TOTALS, cnt: n });
/** Window i (1-minute windows from T0) with a count. */
const win = (i: number, n: number | WindowTotals): WindowInput => ({ window_start: T0 + i * MIN, window_end: T0 + (i + 1) * MIN, totals: typeof n === 'number' ? cnt(n) : n });
const seq = (values: (number | WindowTotals)[], from = 0) => values.map((v, i) => win(from + i, v));
const kinds = (ts: Transition[]) => ts.map((t) => t.transition);

describe('metric extraction (8a.2)', () => {
  it('combines sub-aggregates over src_partition; an empty window is count 0, sum 0, min/max/avg null', () => {
    const t = combine([
      { cnt: 3, value_cnt: 2, sum_value: 10, min_value: 1, max_value: 9 },
      { cnt: 2, value_cnt: 2, sum_value: 6, min_value: 2, max_value: 4 },
      { cnt: 1, value_cnt: 0, sum_value: 0, min_value: null, max_value: null },
    ]);
    expect(t).toEqual({ cnt: 6, value_cnt: 4, sum_value: 16, min_value: 1, max_value: 9 });
    expect(['count', 'sum', 'min', 'max', 'avg'].map((m) => metricValue(m as any, t))).toEqual([6, 16, 1, 9, 4]);
    const empty = combine([]);
    expect(['count', 'sum', 'min', 'max', 'avg'].map((m) => metricValue(m as any, empty))).toEqual([0, 0, null, null, null]);
    expect(metricValue('avg', { cnt: 5, value_cnt: 0, sum_value: 0, min_value: null, max_value: null })).toBeNull();
  });
});

describe('conditions (8a.3)', () => {
  const c = (op: RuleCondition['op'], value?: number, clear_value?: number): RuleCondition => ({ op, value, clear_value: clear_value ?? value });
  it.each([
    ['>', 101, true, false],
    ['>', 100, false, true],
    ['>=', 100, true, false],
    ['>=', 99, false, true],
    ['<', 99, true, false],
    ['<', 100, false, true],
    ['<=', 100, true, false],
    ['<=', 101, false, true],
  ] as const)('%s 100 with x=%s: breached %s, cleared %s (no hysteresis: complements)', (op, x, b, cl) => {
    const e = evaluate(c(op, 100), x, null, 1);
    expect([e.breached, e.cleared]).toEqual([b, cl]);
  });

  it('hysteresis: > 100 clear 80: 90 is neither (the band)', () => {
    const e = evaluate(c('>', 100, 80), 90, null, 1);
    expect(e).toMatchObject({ breached: false, cleared: false, evaluable: true });
    expect(evaluate(c('>', 100, 80), 80, null, 1).cleared).toBe(true);
  });

  it('rate of change: vs the previous window; prev 0 or null is never breached nor cleared (held)', () => {
    expect(evaluate(c('rate_of_change_pct_gt', 50, 20), 160, 100, 1)).toMatchObject({ breached: true, observed: 60 });
    expect(evaluate(c('rate_of_change_pct_gt', 50, 20), 115, 100, 1)).toMatchObject({ breached: false, cleared: true });
    expect(evaluate(c('rate_of_change_pct_gt', 50, 20), 130, 100, 1)).toMatchObject({ breached: false, cleared: false }); // band
    expect(evaluate(c('rate_of_change_pct_lt', 30, 10), 60, 100, 1)).toMatchObject({ breached: true, observed: -40 });
    expect(evaluate(c('rate_of_change_pct_lt', 30, 10), 95, 100, 1)).toMatchObject({ breached: false, cleared: true });
    expect(evaluate(c('rate_of_change_pct_gt', 50), 1_000, 0, 1)).toMatchObject({ breached: false, cleared: false, evaluable: false });
    expect(evaluate(c('rate_of_change_pct_gt', 50), 1_000, null, 1)).toMatchObject({ evaluable: false });
    expect(evaluate(c('rate_of_change_pct_lt', 50), -60, -100, 1)).toMatchObject({ observed: 40 }); // |prev|
  });

  it('absent: count == 0; a null value is held for every other op', () => {
    expect(evaluate({ op: 'absent' }, 0, null, 0)).toMatchObject({ breached: true, cleared: false });
    expect(evaluate({ op: 'absent' }, 3, null, 3)).toMatchObject({ breached: false, cleared: true });
    expect(evaluate(c('>', 1), null, null, 5)).toMatchObject({ breached: false, cleared: false, evaluable: false });
  });
});

describe('state machine (8a.4): every row of the transition table', () => {
  it('OK -> PENDING (internal, alert_id = rule_id:window_start) -> FIRING (action) after for_windows', () => {
    const r = rule({ for_windows: 2 });
    const a = step(initialState(), r, win(0, 150));
    expect(a.next).toMatchObject({ state: 'PENDING', breachStreak: 1, alertId: `r_1:${T0}` });
    expect(a.transitions).toEqual([{ rule_id: 'r_1', alert_id: `r_1:${T0}`, transition: 'PENDING', seq: 1, window_start: T0, window_end: T0 + MIN, value: 150, threshold: 100, action: false }]);
    const b = step(a.next, r, win(1, 120));
    expect(b.next.state).toBe('FIRING');
    expect(b.transitions).toEqual([{ rule_id: 'r_1', alert_id: `r_1:${T0}`, transition: 'FIRING', seq: 2, window_start: T0 + MIN, window_end: T0 + 2 * MIN, value: 120, threshold: 100, action: true }]);
  });

  it('PENDING, not breached -> OK with PENDING_CANCELLED (internal)', () => {
    const r = rule({ for_windows: 3 });
    const { state, transitions } = run(r, seq([150, 150, 10]));
    expect(state.state).toBe('OK');
    expect(kinds(transitions)).toEqual(['PENDING', 'PENDING_CANCELLED']);
    expect(transitions[1]).toMatchObject({ action: false, seq: 2 });
  });

  it('FIRING, cleared for clear_windows consecutive windows -> RESOLVED (action), cooldownUntil = window_end + cooldown_s', () => {
    const r = rule({ clear_windows: 2, cooldown_s: 300 });
    const { state, transitions } = run(r, seq([150, 10, 10]));
    expect(kinds(transitions)).toEqual(['PENDING', 'FIRING', 'RESOLVED']);
    expect(transitions[2]).toMatchObject({ seq: 3, action: true, window_end: T0 + 3 * MIN, threshold: 100 });
    expect(state).toMatchObject({ state: 'RESOLVED', cooldownUntil: T0 + 3 * MIN + 300_000 });
  });

  it('FIRING in the hysteresis band (between clear_value and value): stays FIRING, clearStreak reset', () => {
    const r = rule({ condition: { op: '>', value: 100, clear_value: 80 }, clear_windows: 2 });
    const { state, transitions } = run(r, seq([150, 70, 90, 70]));
    expect(kinds(transitions)).toEqual(['PENDING', 'FIRING']); // 70 (clear 1), 90 (band: reset), 70 (clear 1 again)
    expect(state).toMatchObject({ state: 'FIRING', clearStreak: 1 });
    expect(kinds(run(r, seq([150, 70, 90, 70, 75])).transitions)).toEqual(['PENDING', 'FIRING', 'RESOLVED']);
  });

  it('PENDING with its streak complete but still in cooldown: held, suppressed_cooldown; fires once the cooldown is over', () => {
    const r = rule({ cooldown_s: 180 }); // 3 windows
    const { transitions, suppressed, state } = run(r, seq([150, 10, 150, 150]));
    // RESOLVED at end of window 1 (T0+2m) -> cooldown until T0+5m; window 2 ends T0+3m, window 3 ends T0+4m: held
    expect(kinds(transitions)).toEqual(['PENDING', 'FIRING', 'RESOLVED', 'PENDING']);
    expect(suppressed.cooldown).toBe(2);
    expect(state.state).toBe('PENDING');
    const more = run(r, seq([150, 10, 150, 150, 150]));
    expect(kinds(more.transitions)).toEqual(['PENDING', 'FIRING', 'RESOLVED', 'PENDING', 'FIRING']); // window 4 ends T0+5m
    expect(more.transitions.at(-1)).toMatchObject({ window_end: T0 + 5 * MIN, alert_id: `r_1:${T0 + 2 * MIN}` });
  });

  it('a window at or before the last one is a replay / duplicate: ignored', () => {
    const r = rule();
    const a = run(r, seq([150, 10]));
    const replay = step(a.state, r, win(0, 150));
    expect(replay).toEqual({ next: a.state, transitions: [], suppressed: 'duplicate' });
    expect(step(a.state, r, win(1, 500)).suppressed).toBe('duplicate'); // same window_start, other content
  });

  it('FIRING, rule disabled -> RESOLVED reason rule_disabled (action); PENDING -> PENDING_CANCELLED; OK: nothing', () => {
    const r = rule({ cooldown_s: 60 });
    const firing = run(r, seq([150])).state;
    const d = disable(firing, r, T0 + 5 * MIN);
    expect(d.transitions).toEqual([{ rule_id: 'r_1', alert_id: `r_1:${T0}`, transition: 'RESOLVED', seq: 3, window_start: T0, window_end: T0 + 5 * MIN, value: null, threshold: null, reason: 'rule_disabled', action: true }]);
    expect(d.next).toMatchObject({ state: 'RESOLVED', cooldownUntil: T0 + 6 * MIN });
    const pending = run(rule({ for_windows: 3 }), seq([150])).state;
    expect(disable(pending, r, T0 + MIN).transitions[0]).toMatchObject({ transition: 'PENDING_CANCELLED', action: false });
    expect(disable(initialState(), r, T0).transitions).toEqual([]);
  });

  it.each([1, 2, 5])('for_windows %i: FIRING exactly at the for_windows-th breaching window', (n) => {
    const { transitions } = run(rule({ for_windows: n }), seq(Array(n + 2).fill(150)));
    const firing = transitions.find((t) => t.transition === 'FIRING')!;
    expect(firing.window_start).toBe(T0 + (n - 1) * MIN);
    expect(transitions.filter((t) => t.transition === 'FIRING')).toHaveLength(1);
    expect(transitions[0].transition).toBe('PENDING'); // for_windows 1 still records PENDING
  });

  it('null values (avg of windows without values) hold the state: neither cancel PENDING nor count toward clearing', () => {
    const r = rule({ metric: 'avg', condition: { op: '>', value: 5, clear_value: 5 }, for_windows: 2, clear_windows: 1 });
    const v = (avg: number | null): WindowTotals => (avg === null ? { ...EMPTY_TOTALS, cnt: 3 } : { cnt: 1, value_cnt: 1, sum_value: avg, min_value: avg, max_value: avg });
    expect(run(r, seq([v(9), v(null), v(9)])).transitions.map((t) => t.transition)).toEqual(['PENDING', 'FIRING']);
    expect(run(r, seq([v(9), v(9), v(null), v(null)])).state.state).toBe('FIRING');
  });

  it('absence: FIRING when a window has no events (the caller feeds missing windows as empty), RESOLVED when they come back', () => {
    const r = rule({ condition: { op: 'absent' }, for_windows: 2 });
    const { transitions } = run(r, seq([5, 0, 0, 0, 4]));
    expect(kinds(transitions)).toEqual(['PENDING', 'FIRING', 'RESOLVED']);
    expect(transitions[1]).toMatchObject({ value: 0, threshold: null });
  });

  it('rate of change: prev 0 / null never breaches; a 60 % rise fires, falling back clears', () => {
    const r = rule({ condition: { op: 'rate_of_change_pct_gt', value: 50, clear_value: 20 } });
    expect(kinds(run(r, seq([0, 100])).transitions)).toEqual([]); // 0 -> 100: prev 0, undefined
    expect(kinds(run(r, seq([100, 160, 170, 150])).transitions)).toEqual(['PENDING', 'FIRING', 'RESOLVED']); // +60 %, +6 %, -12 %
  });

  it('every transition carries {rule_id, alert_id, transition, seq, window_start, window_end, value, threshold}; seq per episode', () => {
    const { transitions } = run(rule(), seq([150, 10, 10, 150, 10]));
    expect(transitions.map((t) => [t.transition, t.seq, t.alert_id])).toEqual([
      ['PENDING', 1, `r_1:${T0}`],
      ['FIRING', 2, `r_1:${T0}`],
      ['RESOLVED', 3, `r_1:${T0}`],
      ['PENDING', 1, `r_1:${T0 + 3 * MIN}`],
      ['FIRING', 2, `r_1:${T0 + 3 * MIN}`],
      ['RESOLVED', 3, `r_1:${T0 + 3 * MIN}`],
    ]);
  });
});

describe('properties (8a.6)', () => {
  const arbRule = fc.record({
    rule_id: fc.constant('r_p'),
    metric: fc.constant('count' as const),
    condition: fc.integer({ min: 1, max: 50 }).chain((v) => fc.integer({ min: 0, max: v }).map((cv) => ({ op: '>' as const, value: v, clear_value: cv }))),
    for_windows: fc.integer({ min: 1, max: 5 }),
    clear_windows: fc.integer({ min: 1, max: 5 }),
    cooldown_s: fc.integer({ min: 0, max: 600 }),
  });
  const arbValues = fc.array(fc.integer({ min: 0, max: 100 }), { minLength: 1, maxLength: 200 });

  it('feeding a sequence twice (the second time as a replay) gives the same transitions as once', () => {
    fc.assert(
      fc.property(arbRule, arbValues, (r, vals) => {
        const ws = seq(vals);
        const once = run(r, ws);
        const twice = run(r, ws, once.state);
        expect(twice.transitions).toEqual([]);
        expect(twice.suppressed.duplicate).toBe(ws.length);
        expect(twice.state).toEqual(once.state);
      }),
      { numRuns: 500 },
    );
  });

  it('FIRING and RESOLVED strictly alternate, starting with FIRING; no FIRING inside a cooldown', () => {
    fc.assert(
      fc.property(arbRule, arbValues, (r, vals) => {
        const actions = run(r, seq(vals)).transitions.filter((t) => t.action);
        let cooldownUntil = -Infinity;
        actions.forEach((t, i) => {
          expect(t.transition).toBe(i % 2 === 0 ? 'FIRING' : 'RESOLVED');
          if (t.transition === 'FIRING') expect(t.window_end).toBeGreaterThanOrEqual(cooldownUntil);
          else cooldownUntil = t.window_end + r.cooldown_s * 1000;
        });
      }),
      { numRuns: 500 },
    );
  });

  it('a sequence split anywhere and fed in two parts gives the same result (the state carries everything)', () => {
    fc.assert(
      fc.property(arbRule, arbValues, fc.nat(), (r, vals, cut) => {
        const ws = seq(vals);
        const k = cut % (ws.length + 1);
        const a = run(r, ws.slice(0, k));
        const b = run(r, ws.slice(k), structuredClone(a.state) as AlertState);
        expect([...a.transitions, ...b.transitions]).toEqual(run(r, ws).transitions);
      }),
      { numRuns: 300 },
    );
  });
});

describe('flapping (8a.6)', () => {
  const flapping = Array.from({ length: 100 }, (_, i) => (i % 2 === 0 ? 101 : 99)); // +-1 around 100

  it('for_windows 1, no hysteresis: fires and resolves on almost every window', () => {
    const t = run(rule({ condition: { op: '>', value: 100, clear_value: 100 } }), seq(flapping)).transitions.filter((x) => x.action);
    expect(t.length).toBeGreaterThanOrEqual(90);
  });

  it('for_windows 2, clear_value = value x 0.8: at most one FIRING / RESOLVED pair', () => {
    const t = run(rule({ condition: { op: '>', value: 100, clear_value: 80 }, for_windows: 2 }), seq(flapping)).transitions.filter((x) => x.action);
    expect(t.length).toBeLessThanOrEqual(2);
  });
});
