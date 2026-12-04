// S5-F7 (step 8a): the alert state machine of ONE rule. Pure: step() takes the state and the next closed window and
// returns the next state and what happened. No clock: everything is in event time (window_start / window_end).
//
//   OK ──breach──> PENDING ──breach x for_windows (and out of cooldown)──> FIRING ──clear x clear_windows──> RESOLVED
//    ^                │ not breached                                          │ hysteresis band: held, clearStreak 0
//    └── PENDING_CANCELLED ◄─┘                                                 │ rule disabled: RESOLVED (rule_disabled)
//   RESOLVED behaves like OK, with cooldownUntil = window_end + cooldown_s: no FIRING before it.
//
// Windows MUST be fed in ascending window_start, every window (the caller, step 8b, feeds missing windows as empty
// ones): streaks count consecutive WINDOWS, not consecutive aggregates. A window at or before the last one seen is
// a replay or a duplicate: ignored (state unchanged, `suppressed: 'duplicate'`).
//
// An alert episode starts at its PENDING: alert_id = rule_id:window_start of that window; seq counts the transitions
// of the episode (PENDING 1, FIRING 2, RESOLVED 3). (rule_id, alert_id, transition) is the action's idempotency key
// (ADR 0018), so replaying the same windows can never produce a second FIRING of the same episode.
import { evaluate } from './condition.js';
import { metricValue } from './metric.js';
import type { WindowTotals } from './metric.js';
import type { RuleDefinition } from './model.js';

export type AlertStateName = 'OK' | 'PENDING' | 'FIRING' | 'RESOLVED';
export type TransitionKind = 'PENDING' | 'PENDING_CANCELLED' | 'FIRING' | 'RESOLVED';
/** FIRING and RESOLVED reach the notifier; PENDING / PENDING_CANCELLED are history only. */
export const ACTION_TRANSITIONS: ReadonlySet<TransitionKind> = new Set(['FIRING', 'RESOLVED']);

export interface AlertState {
  state: AlertStateName;
  breachStreak: number;
  clearStreak: number;
  /** window_start of the last window applied (null before the first). */
  lastWindowStart: number | null;
  /** The metric of the last window applied (rate-of-change input). */
  prevValue: number | null;
  /** The current (or last) episode: rule_id:window_start of its PENDING. */
  alertId: string | null;
  /** Transitions of the current episode so far. */
  seq: number;
  /** Event time (ms) before which no FIRING happens (set on RESOLVED). */
  cooldownUntil: number | null;
  /** window_end of the last FIRING. */
  lastFiredAt: number | null;
}

/** A rule as the state machine needs it: its definition plus its id. */
export type EvalRule = Pick<RuleDefinition, 'metric' | 'condition' | 'for_windows' | 'clear_windows' | 'cooldown_s'> & { rule_id: string };

export interface WindowInput {
  window_start: number;
  window_end: number;
  totals: WindowTotals;
}

export interface Transition {
  rule_id: string;
  alert_id: string;
  transition: TransitionKind;
  seq: number;
  window_start: number;
  window_end: number;
  /** The metric of the window (the percent change for rate ops; the count for absent); null when not evaluable. */
  value: number | null;
  /** condition.value for PENDING / FIRING, clear_value for RESOLVED / PENDING_CANCELLED; null for absent. */
  threshold: number | null;
  /** Set when the transition is not caused by a window. */
  reason?: 'rule_disabled';
  /** FIRING / RESOLVED: the notifier acts on it. */
  action: boolean;
}

export type Suppressed = 'duplicate' | 'cooldown';

export interface StepResult {
  next: AlertState;
  transitions: Transition[];
  /** duplicate: the window was ignored. cooldown: FIRING was due but held (counted, state stays PENDING). */
  suppressed?: Suppressed;
}

export const initialState = (): AlertState => ({
  state: 'OK',
  breachStreak: 0,
  clearStreak: 0,
  lastWindowStart: null,
  prevValue: null,
  alertId: null,
  seq: 0,
  cooldownUntil: null,
  lastFiredAt: null,
});

export function step(s: AlertState, rule: EvalRule, w: WindowInput): StepResult {
  if (s.lastWindowStart !== null && w.window_start <= s.lastWindowStart) return { next: s, transitions: [], suppressed: 'duplicate' };

  const value = metricValue(rule.metric, w.totals);
  const e = evaluate(rule.condition, value, s.prevValue, w.totals.cnt);
  const n: AlertState = { ...s, lastWindowStart: w.window_start, prevValue: value };
  const out: Transition[] = [];
  let suppressed: Suppressed | undefined;
  const fireThreshold = rule.condition.value ?? null;
  const clearThreshold = rule.condition.clear_value ?? rule.condition.value ?? null;
  const emit = (transition: TransitionKind, threshold: number | null) => {
    n.seq += 1;
    out.push({ rule_id: rule.rule_id, alert_id: n.alertId as string, transition, seq: n.seq, window_start: w.window_start, window_end: w.window_end, value: e.observed, threshold, action: ACTION_TRANSITIONS.has(transition) });
  };
  /** PENDING with its streak complete: FIRING, unless still in cooldown (then held, counted). */
  const maybeFire = () => {
    if (n.breachStreak < rule.for_windows) return;
    if (n.cooldownUntil !== null && w.window_end < n.cooldownUntil) {
      suppressed = 'cooldown';
      return;
    }
    n.state = 'FIRING';
    n.clearStreak = 0;
    n.lastFiredAt = w.window_end;
    emit('FIRING', fireThreshold);
  };

  switch (s.state) {
    case 'OK':
    case 'RESOLVED':
      if (e.breached) {
        n.state = 'PENDING';
        n.breachStreak = 1;
        n.clearStreak = 0;
        n.alertId = `${rule.rule_id}:${w.window_start}`;
        n.seq = 0;
        emit('PENDING', fireThreshold); // for_windows 1 still records PENDING (history), then fires in the same step
        maybeFire();
      }
      break;
    case 'PENDING':
      if (e.breached) {
        n.breachStreak += 1;
        maybeFire();
      } else if (e.evaluable) {
        emit('PENDING_CANCELLED', clearThreshold);
        n.state = 'OK';
        n.breachStreak = 0;
      } // not evaluable (null value): held
      break;
    case 'FIRING':
      if (e.cleared) {
        n.clearStreak += 1;
        if (n.clearStreak >= rule.clear_windows) {
          emit('RESOLVED', clearThreshold);
          n.state = 'RESOLVED';
          n.breachStreak = 0;
          n.clearStreak = 0;
          n.cooldownUntil = w.window_end + rule.cooldown_s * 1000;
        }
      } else if (e.evaluable) {
        n.clearStreak = 0; // still breached, or in the hysteresis band between clear_value and value
      } // not evaluable: held, streak kept
      break;
  }
  return { next: n, transitions: out, ...(suppressed ? { suppressed } : {}) };
}

/**
 * The rule was disabled or deleted while FIRING: RESOLVED with reason rule_disabled (an open alert must not stay open
 * forever). `at` = the event time of the change as the caller sees it (the last window_end). PENDING just ends
 * (PENDING_CANCELLED); OK / RESOLVED: nothing.
 */
export function disable(s: AlertState, rule: EvalRule, at: number): StepResult {
  if (s.state !== 'FIRING' && s.state !== 'PENDING') return { next: s, transitions: [] };
  const transition: TransitionKind = s.state === 'FIRING' ? 'RESOLVED' : 'PENDING_CANCELLED';
  const seq = s.seq + 1;
  const t: Transition = { rule_id: rule.rule_id, alert_id: s.alertId as string, transition, seq, window_start: s.lastWindowStart ?? at, window_end: at, value: null, threshold: null, reason: 'rule_disabled', action: ACTION_TRANSITIONS.has(transition) };
  const next: AlertState = { ...s, state: transition === 'RESOLVED' ? 'RESOLVED' : 'OK', seq, breachStreak: 0, clearStreak: 0, cooldownUntil: transition === 'RESOLVED' ? at + rule.cooldown_s * 1000 : s.cooldownUntil };
  return { next, transitions: [t] };
}

/** Feed a whole sequence (tests, replays): the final state and every transition, in order. */
export function run(rule: EvalRule, windows: Iterable<WindowInput>, from: AlertState = initialState()): { state: AlertState; transitions: Transition[]; suppressed: Record<Suppressed, number> } {
  let state = from;
  const transitions: Transition[] = [];
  const suppressed: Record<Suppressed, number> = { duplicate: 0, cooldown: 0 };
  for (const w of windows) {
    const r = step(state, rule, w);
    state = r.next;
    transitions.push(...r.transitions);
    if (r.suppressed) suppressed[r.suppressed]++;
  }
  return { state, transitions, suppressed };
}
