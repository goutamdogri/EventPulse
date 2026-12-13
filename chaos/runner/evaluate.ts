// The pure part of a run (Stage 7 step 10.2): steady state, abort conditions with `for`, time to detect, time to
// recover, error budget consumed, the verdict. The runner feeds it samples; the unit tests feed it recorded ones.
import type { Check, Experiment } from './experiment.ts';
import { seconds } from './experiment.ts';

/** one poll (every 5 s): each steady-state check's value (null = no series), each abort condition's state */
export interface Sample {
  t: number;
  steady: Record<string, number | null>;
  /** abort conditions by index: true (series present), false, null (Prometheus unreachable) */
  abort: (boolean | null)[];
}
export interface AlertSeen {
  name: string;
  severity: string;
  startsAt: number;
  endsAt?: number;
}

export function checkOk(c: Check, v: number | null | undefined): boolean {
  if (v === null || v === undefined || Number.isNaN(v)) return (c.missing ?? 'ok') === 'ok';
  return (c.max === undefined || v <= c.max) && (c.min === undefined || v >= c.min);
}
export const steadyOk = (checks: Check[], s: Sample): boolean => checks.every((c) => checkOk(c, s.steady[c.name]));
export const failing = (checks: Check[], s: Sample): string[] => checks.filter((c) => !checkOk(c, s.steady[c.name])).map((c) => `${c.name}=${s.steady[c.name] ?? 'none'}`);

/** abort conditions with `for`: true continuously for at least `for` (unknown keeps the state, neither true nor false) */
export class AbortTracker {
  private readonly since: (number | null)[];
  private readonly forS: number[];
  constructor(conds: { for?: string }[]) {
    this.since = conds.map(() => null);
    this.forS = conds.map((c) => (c.for ? seconds(c.for) : 0));
  }
  /** the index of the first condition that has now held long enough, else -1 */
  update(s: Sample): number {
    for (let i = 0; i < this.since.length; i++) {
      const v = s.abort[i];
      if (v === false) this.since[i] = null;
      else if (v === true && this.since[i] === null) this.since[i] = s.t;
      const st = this.since[i];
      if (v === true && st !== null && s.t - st >= this.forS[i] * 1000) return i;
    }
    return -1;
  }
}

/** injection -> first related alert firing (expected alerts; with none expected, any page); null = not detected */
export function mttd(injectAt: number, alerts: AlertSeen[], expected: string[], toleranceMs = 0): { s: number | null; by: string | null } {
  const related = alerts.filter((a) => a.startsAt >= injectAt - toleranceMs && (expected.length ? expected.includes(a.name) : a.severity === 'page')).sort((a, b) => a.startsAt - b.startsAt);
  return related[0] ? { s: Math.max(0, (related[0].startsAt - injectAt) / 1000), by: related[0].name } : { s: null, by: null };
}

/**
 * injection -> recovered: the first sample after the last steady-state violation that follows the injection, when the
 * samples after it cover at least `windowS` (all steady, by construction). No violation after the injection: 0 and
 * impact false. Not enough steady samples after the last violation: null (not recovered while recording).
 */
export function mttr(samples: Sample[], checks: Check[], injectAt: number, windowS: number): { s: number | null; impact: boolean; recoveredAt: number | null } {
  const after = samples.filter((s) => s.t >= injectAt).sort((a, b) => a.t - b.t);
  let last = -1;
  after.forEach((s, i) => {
    if (!steadyOk(checks, s)) last = i;
  });
  if (last === -1) return { s: 0, impact: false, recoveredAt: injectAt };
  const start = after[last + 1];
  if (!start) return { s: null, impact: true, recoveredAt: null };
  const end = after[after.length - 1];
  if (end.t - start.t < windowS * 1000) return { s: null, impact: true, recoveredAt: null };
  return { s: (start.t - injectAt) / 1000, impact: true, recoveredAt: start.t };
}

/** the share of the SLO's whole error budget (window, target) burnt by `errorRatio` over `runS` seconds */
export function budgetConsumed(errorRatio: number | null, runS: number, target: number, sloWindowS: number): number | null {
  if (errorRatio === null || Number.isNaN(errorRatio)) return null;
  return (Math.max(0, errorRatio) * runS) / (sloWindowS * (1 - target));
}

export interface Audit {
  accepted: number;
  stored: number;
  lost: number;
  duplicates: number;
  drained: boolean;
}
export interface Verdict {
  result: 'confirmed' | 'refuted' | 'aborted';
  /** what the file expected (the self-test expects an abort) */
  as_expected: boolean;
  reasons: string[];
}
export function verdict(e: Experiment, o: { aborted: string | null; mttdS: number | null; mttrS: number | null; alerts: AlertSeen[]; injectAt: number; audit: Audit | null }): Verdict {
  if (o.aborted) return { result: 'aborted', as_expected: e.expect.aborts === true, reasons: [`aborted: ${o.aborted}`] };
  const reasons: string[] = [];
  if (e.expect.aborts) reasons.push('expected an abort condition to trip; none did');
  const fired = new Set(o.alerts.filter((a) => a.startsAt >= o.injectAt).map((a) => a.name));
  for (const a of e.expect.alerts) if (!fired.has(a)) reasons.push(`expected alert ${a} did not fire`);
  for (const a of e.expect.no_alerts ?? []) if (fired.has(a)) reasons.push(`${a} fired`);
  if (e.expect.alerts.length === 0) for (const a of o.alerts) if (a.severity === 'page' && a.startsAt >= o.injectAt) reasons.push(`page ${a.name} fired; the hypothesis expects no page`);
  const within = seconds(e.expect.recover_within);
  if (o.mttrS === null) reasons.push('steady state did not hold again while recording');
  else if (o.mttrS > within) reasons.push(`recovered in ${Math.round(o.mttrS)} s, expected within ${within} s`);
  if (e.expect.audit === 'reconciles') {
    if (!o.audit) reasons.push('no audit (the run had no load)');
    else {
      if (!o.audit.drained) reasons.push('the audit never drained');
      if (o.audit.lost > 0) reasons.push(`${o.audit.lost} acknowledged event(s) lost`);
    }
  }
  return { result: reasons.length ? 'refuted' : 'confirmed', as_expected: reasons.length === 0, reasons: [...new Set(reasons)] };
}
