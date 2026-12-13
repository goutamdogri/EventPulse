// The pass conditions of a rollout under load (Stage 7 step 9.1). Pure: the CLI measures, this decides.
//
//   failed      every answer that is not a 202, except 429 (rate limiting would happen without a deploy too; reported,
//               and a 429 rate during the rollout above the baseline's is a warning), connection errors included   == 0
//   lost        acknowledged (202) but not in ClickHouse once drained                                               == 0
//   extra       stored beyond the 202s: only answers without a verdict (5xx, network error) may have been stored     <= unknown
//   duplicates  stored copies of one event not merged yet: at-least-once across a rebalance                          <= bound
//   lag         every consumer group back to its baseline (+ slack) after the rollout                                 yes
//   pages       no page-severity alert fired between the start of the load and the end                               none
//   rollout     completed within its timeout                                                                         yes
//   restarts    no container restarted (a crash is not a rollout)                                                    == 0
export interface K6Phase {
  requests: number;
  failed: number;
  by_status: Record<string, number>;
  latency_ms: Record<string, number> | null;
  dropped_iterations: number;
  seconds: number;
}

export interface Measurements {
  phases: { before: K6Phase; during: K6Phase; after: K6Phase };
  stored: { distinct: number; rows: number; drained: boolean };
  lag: Record<string, { baseline: number | null; end: number | null }>;
  pages_fired: string[];
  rollout: { completed: boolean; seconds: number; detail?: string };
  restarts: number;
  rebalances: number | null;
}

export interface Thresholds {
  /** copies not merged yet, as a share of the 202s (default 0.02, MAX_DUPLICATE_RATIO) */
  maxDuplicateRatio: number;
  /** absolute floor of the duplicate bound (default 50 rows): a short run must not fail on a handful */
  minDuplicateBound: number;
  /** lag allowed above the baseline at the end (default 200 records, LAG_SLACK) */
  lagSlack: number;
}
export const DEFAULT_THRESHOLDS: Thresholds = { maxDuplicateRatio: 0.02, minDuplicateBound: 50, lagSlack: 200 };

export interface Verdict {
  clean: boolean;
  failures: string[];
  warnings: string[];
  totals: { requests: number; accepted: number; failed: number; rate_limited: number; unknown: number; lost: number; extra: number; duplicates: number; duplicate_bound: number };
  error_codes: Record<string, number>;
}

const phases = (m: Measurements) => [m.phases.before, m.phases.during, m.phases.after];
const sum = (xs: number[]) => xs.reduce((a, b) => a + b, 0);
export const s = (p: K6Phase, k: string) => p.by_status[k] ?? 0;
/** answers whose outcome is unknown: the event may or may not be stored */
export const unknownOf = (p: K6Phase) => s(p, 'other_5xx') + s(p, 'network_error') + s(p, '503');

export function judge(m: Measurements, t: Thresholds = DEFAULT_THRESHOLDS): Verdict {
  const failures: string[] = [];
  const warnings: string[] = [];
  const ps = phases(m);
  const requests = sum(ps.map((p) => p.requests));
  const accepted = sum(ps.map((p) => s(p, '202')));
  const rateLimited = sum(ps.map((p) => s(p, '429')));
  const failed = sum(ps.map((p) => p.failed)) - rateLimited;
  const unknown = sum(ps.map(unknownOf));
  const error_codes: Record<string, number> = {};
  for (const p of ps) for (const [k, v] of Object.entries(p.by_status)) if (k !== '202' && v > 0) error_codes[k] = (error_codes[k] ?? 0) + v;

  if (failed > 0) {
    const where = (['before', 'during', 'after'] as const).filter((k) => m.phases[k].failed - s(m.phases[k], '429') > 0).map((k) => `${k} ${m.phases[k].failed - s(m.phases[k], '429')}`);
    failures.push(`${failed} failed request(s) (${where.join(', ')}): ${JSON.stringify(error_codes)}`);
  }
  if (rateLimited > 0) {
    const rate = (p: K6Phase) => (p.seconds > 0 ? s(p, '429') / p.seconds : 0);
    if (rate(m.phases.during) > rate(m.phases.before) * 1.5 + 0.1) warnings.push(`429s rose during the rollout (${rate(m.phases.before).toFixed(2)}/s before, ${rate(m.phases.during).toFixed(2)}/s during): the limiter, not the deploy?`);
    else warnings.push(`${rateLimited} rate-limited (429) answers, not counted as failures`);
  }
  const dropped = sum(ps.map((p) => p.dropped_iterations));
  if (dropped > 0) warnings.push(`k6 dropped ${dropped} iteration(s): the load generator fell behind the target rate (results still valid, the rate was lower)`);

  const lost = Math.max(0, accepted - m.stored.distinct);
  const extra = Math.max(0, m.stored.distinct - accepted);
  if (!m.stored.drained) failures.push(`not drained: ${m.stored.distinct} of ${accepted} acknowledged events stored when the wait ended (lost cannot be decided)`);
  else if (lost > 0) failures.push(`${lost} acknowledged event(s) missing from ClickHouse (accepted ${accepted}, stored ${m.stored.distinct})`);
  if (extra > unknown) failures.push(`${extra} stored event(s) beyond the 202s but only ${unknown} answer(s) without a verdict: another writer, or a counting bug`);

  const duplicates = Math.max(0, m.stored.rows - m.stored.distinct);
  const duplicate_bound = Math.max(t.minDuplicateBound, Math.ceil(accepted * t.maxDuplicateRatio));
  if (duplicates > duplicate_bound) failures.push(`${duplicates} duplicate row(s) not merged yet, above the bound ${duplicate_bound} (${t.maxDuplicateRatio * 100}% of ${accepted})`);

  for (const [g, l] of Object.entries(m.lag)) {
    if (l.end === null) warnings.push(`lag of ${g}: no data at the end (exporter?)`);
    else if (l.end > (l.baseline ?? 0) + t.lagSlack) failures.push(`lag of ${g} did not return to baseline: ${l.end} at the end, ${l.baseline ?? 0} before (+${t.lagSlack} allowed)`);
  }
  if (m.pages_fired.length > 0) failures.push(`page(s) fired: ${m.pages_fired.join(', ')}`);
  if (!m.rollout.completed) failures.push(`rollout not completed${m.rollout.detail ? `: ${m.rollout.detail}` : ''}`);
  if (m.restarts > 0) failures.push(`${m.restarts} container restart(s) during the run (a crash, not a rollout)`);

  return {
    clean: failures.length === 0,
    failures,
    warnings,
    totals: { requests, accepted, failed, rate_limited: rateLimited, unknown, lost, extra, duplicates, duplicate_bound },
    error_codes,
  };
}
