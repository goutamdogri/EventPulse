// The rule model (S5-F7) and its parser. Pure: used by admin-api to validate and normalize what it stores
// (rules.definition), and by the rule engine (step 8b) to read it back.
//
// A rule watches ONE aggregate series of a tenant (event_type x window spec the processor emits) and fires an action
// when a condition holds for `for_windows` consecutive closed windows:
//
//   {
//     "name": "orders failing", "metric": "count", "event_type": "order.failed", "window": "1m",
//     "condition": { "op": ">", "value": 100, "clear_value": 80 },
//     "for_windows": 2, "clear_windows": 1, "cooldown_s": 300,
//     "action": { "type": "webhook", "endpoint_id": "e_..." }, "severity": "warning"
//   }
//
//   metric        count | sum | min | max | avg  (avg = sum / value_cnt; min, max, avg are null for a window with no
//                 numeric values, and a null value neither breaches nor clears)
//   window        a window spec the processor emits: 1m | 1h | 5m_s1m
//   op            > >= < <=                      threshold on the metric
//                 rate_of_change_pct_gt / _lt    percent change vs the previous window; value is a magnitude in
//                                                percent (> 0): _gt = rose by more than value %, _lt = fell by
//                                                more than value % (step 8a)
//                 absent                         count == 0 in the window (metric must be count, no value)
//   clear_value   hysteresis: FIRING resolves only when the metric is on the safe side of clear_value (default = value,
//                 i.e. no hysteresis). It must not be on the breaching side of value.
//   for_windows   consecutive breaching windows before FIRING (1..60, default 1)
//   clear_windows consecutive clear windows before RESOLVED (1..60, default 1)
//   cooldown_s    after RESOLVED, no new FIRING for this long, in EVENT time (0..86400, default 0)
//
// Unknown keys are errors at every level: a typo must not become a rule that silently never fires.

import { ENDPOINT_ID_RE } from './id.js';

export const METRICS = ['count', 'sum', 'min', 'max', 'avg'] as const;
export const WINDOWS = ['1m', '1h', '5m_s1m'] as const;
export const THRESHOLD_OPS = ['>', '>=', '<', '<='] as const;
export const RATE_OPS = ['rate_of_change_pct_gt', 'rate_of_change_pct_lt'] as const;
export const OPS = [...THRESHOLD_OPS, ...RATE_OPS, 'absent'] as const;
export const SEVERITIES = ['warning', 'critical'] as const;
export const ACTION_TYPES = ['webhook'] as const;
export const EVENT_TYPE_RE = /^[A-Za-z0-9_.:-]{1,64}$/;

export type Metric = (typeof METRICS)[number];
export type WindowSpec = (typeof WINDOWS)[number];
export type Op = (typeof OPS)[number];
export type Severity = (typeof SEVERITIES)[number];

export interface RuleCondition {
  op: Op;
  /** Absent for op "absent". */
  value?: number;
  /** Absent for op "absent"; otherwise always set after parsing (default = value). */
  clear_value?: number;
}

/** A normalized rule definition: what rules.definition stores (defaults filled in). Ids live in their own columns. */
export interface RuleDefinition {
  name: string;
  description?: string;
  metric: Metric;
  event_type: string;
  window: WindowSpec;
  condition: RuleCondition;
  for_windows: number;
  clear_windows: number;
  cooldown_s: number;
  action: { type: 'webhook'; endpoint_id: string };
  severity: Severity;
}

export interface RuleError {
  path: string;
  message: string;
}

export type ParseResult = { ok: true; rule: RuleDefinition } | { ok: false; errors: RuleError[] };

const TOP_KEYS = ['name', 'description', 'metric', 'event_type', 'window', 'condition', 'for_windows', 'clear_windows', 'cooldown_s', 'action', 'severity'];
const isObject = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v);
const oneOf = <T extends string>(list: readonly T[], v: unknown): v is T => typeof v === 'string' && (list as readonly string[]).includes(v);

/** Parse and normalize a rule body. Never throws: returns every error found, with its JSON path. */
export function parseRule(input: unknown): ParseResult {
  const errors: RuleError[] = [];
  const err = (path: string, message: string) => errors.push({ path, message });
  if (!isObject(input)) return { ok: false, errors: [{ path: '', message: 'must be a JSON object' }] };
  for (const k of Object.keys(input)) if (!TOP_KEYS.includes(k)) err(k, 'unknown field');

  const { name, description, metric, event_type, window, condition, action, severity } = input;
  if (typeof name !== 'string' || name.trim().length < 1 || name.length > 128) err('name', 'must be a string of 1-128 characters');
  if (description !== undefined && (typeof description !== 'string' || description.length > 1024)) err('description', 'must be a string of at most 1024 characters');
  if (!oneOf(METRICS, metric)) err('metric', `must be one of ${METRICS.join(', ')}`);
  if (typeof event_type !== 'string' || !EVENT_TYPE_RE.test(event_type)) err('event_type', 'must be 1-64 of [A-Za-z0-9_.:-]');
  if (!oneOf(WINDOWS, window)) err('window', `must be one of ${WINDOWS.join(', ')} (the window specs the processor emits)`);

  const int = (key: 'for_windows' | 'clear_windows' | 'cooldown_s', min: number, max: number, def: number): number => {
    const v = input[key];
    if (v === undefined) return def;
    if (typeof v !== 'number' || !Number.isInteger(v) || v < min || v > max) {
      err(key, `must be an integer in [${min}, ${max}]`);
      return def;
    }
    return v;
  };
  const for_windows = int('for_windows', 1, 60, 1);
  const clear_windows = int('clear_windows', 1, 60, 1);
  const cooldown_s = int('cooldown_s', 0, 86_400, 0);

  if (severity !== undefined && !oneOf(SEVERITIES, severity)) err('severity', `must be one of ${SEVERITIES.join(', ')}`);

  if (!isObject(action)) err('action', 'must be an object { type: "webhook", endpoint_id }');
  else {
    for (const k of Object.keys(action)) if (k !== 'type' && k !== 'endpoint_id') err(`action.${k}`, 'unknown field');
    if (!oneOf(ACTION_TYPES, action.type)) err('action.type', `must be one of ${ACTION_TYPES.join(', ')}`);
    if (typeof action.endpoint_id !== 'string' || !ENDPOINT_ID_RE.test(action.endpoint_id)) err('action.endpoint_id', 'must be an endpoint id (e_<ulid>)');
  }

  let cond: RuleCondition | undefined;
  if (!isObject(condition)) err('condition', 'must be an object { op, value, clear_value? }');
  else {
    for (const k of Object.keys(condition)) if (!['op', 'value', 'clear_value'].includes(k)) err(`condition.${k}`, 'unknown field');
    const { op, value, clear_value } = condition;
    const finite = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v);
    if (!oneOf(OPS, op)) err('condition.op', `must be one of ${OPS.join(', ')}`);
    else if (op === 'absent') {
      if (value !== undefined) err('condition.value', 'not allowed for op absent');
      if (clear_value !== undefined) err('condition.clear_value', 'not allowed for op absent');
      if (metric !== undefined && metric !== 'count') err('metric', 'must be count for op absent');
      cond = { op };
    } else {
      if (!finite(value)) err('condition.value', 'must be a finite number');
      else if (oneOf(RATE_OPS, op) && value <= 0) err('condition.value', 'must be > 0 (a percentage) for a rate-of-change op');
      if (clear_value !== undefined && !finite(clear_value)) err('condition.clear_value', 'must be a finite number');
      if (finite(value) && finite(clear_value)) {
        // The clear threshold must be on the safe side of the firing one, or the alert could never resolve cleanly.
        // Rate ops take magnitudes (a fall of more than 30 % clears below a fall of 10 %), so both are "above".
        const above = op === '>' || op === '>=' || op === 'rate_of_change_pct_gt' || op === 'rate_of_change_pct_lt';
        if (above && clear_value > value) err('condition.clear_value', `must be <= value for op ${op}`);
        if (!above && clear_value < value) err('condition.clear_value', `must be >= value for op ${op}`);
      }
      if (finite(value)) cond = { op, value, clear_value: finite(clear_value) ? clear_value : value };
    }
  }

  if (errors.length > 0 || !cond) return { ok: false, errors };
  const rule: RuleDefinition = {
    name: (name as string).trim(),
    ...(description !== undefined ? { description: description as string } : {}),
    metric: metric as Metric,
    event_type: event_type as string,
    window: window as WindowSpec,
    condition: cond,
    for_windows,
    clear_windows,
    cooldown_s,
    action: { type: 'webhook', endpoint_id: (action as Record<string, string>).endpoint_id },
    severity: (severity as Severity | undefined) ?? 'warning',
  };
  return { ok: true, rule };
}
