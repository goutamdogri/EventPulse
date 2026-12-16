// R9 Rule engine duplicates and flapping (experiment driver, not a test: run by loadtests/k6/stage-5/R9/run.sh through
// vitest.config.r9.ts, never by `make rules-e2e`). It reuses the rules e2e lane (src/harness.ts): a throw-away tenant,
// admin-api, outbox-relay, aggregates.out and actions topics on the TEST database, and the rule-engine process.
//
// Per seed (R9_SEEDS, default 1,2,3) one lane, four rules on the same oscillating series (count of r9.flap per 1m
// window, seeded uniform integers 85..115 around the threshold 100), 60 windows:
//
//   bare  > 100                     for 1, clear 1, no hysteresis, no cooldown
//   hyst  > 100, clear_value 90     for 1, clear 1
//   for2  > 100                     for 2, clear 2
//   full  > 100, clear_value 90     for 2, clear 2, cooldown 600 s (10 windows)
//
// and three scenarios on that stream, each writing rows to R9_OUT (TSV):
//
//   flap     a fresh engine reads the stream once: transitions per rule, actions written, actions published, golden match
//   replay   offsets deleted, a new engine reads the same stream again: new transitions / actions (expected 0),
//            windows suppressed as duplicates
//   crash:P  for every rule-engine crash point P: state reset, an engine killed at P (2nd hit), a new engine finishes the
//            stream: transitions committed at the crash, total after the restart, duplicate action keys, golden match
//
// The engine listens on R9_ENGINE_PORT (default 8061, scraped by Prometheus job eventpulse-rule-engine) and runs with
// ACTION_RATE_LIMIT_ENABLED=false, so every action the state machine produces is written (no storm suppression).
import { appendFileSync, existsSync, writeFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { CRASH_POINTS } from '@eventpulse/fault-injector';
import { run } from '@eventpulse/rules';
import type { EvalRule, RuleDefinition, WindowTotals } from '@eventpulse/rules';
import { metricValue } from '../../correctness/src/outbox.js';
import type { NodeProcess } from '../../correctness/src/outbox.js';
import { sleep, withAdmin } from '../../../services/sink-clickhouse/test/process-helpers.js';
import { MIN, PARTITIONS, PROBE, RulesLane, metricSeries, produce, sortRows, stats } from '../src/harness.js';
import type { Agg, Placed, Row } from '../src/harness.js';

const OUT = process.env.R9_OUT ?? '/dev/stdout';
const SEEDS = (process.env.R9_SEEDS ?? '1,2,3').split(',').map(Number);
const WINDOWS = Number(process.env.R9_WINDOWS ?? 60);
const PORT = process.env.R9_ENGINE_PORT ?? '8061';
const SCENARIOS = (process.env.R9_SCENARIOS ?? 'flap,replay,crash').split(',');
const T0 = Date.UTC(2026, 11, 4, 9, 0);
const LAST_END = T0 + WINDOWS * MIN;
const TYPE = 'r9.flap';

const COLS = ['ts', 'seed', 'scenario', 'rule', 'windows', 'pending', 'cancelled', 'firing', 'resolved', 'transitions', 'actions', 'golden_transitions', 'golden_actions', 'match', 'published', 'dup_action_keys', 'suppressed_dup', 'committed_at_crash', 'secs'];
if (OUT !== '/dev/stdout' && !existsSync(OUT)) writeFileSync(OUT, COLS.join('\t') + '\n');
const emit = (r: Record<string, string | number | boolean>) => appendFileSync(OUT, COLS.map((c) => String(r[c] ?? '')).join('\t') + '\n');

const VARIANTS: Record<string, Pick<RuleDefinition, 'condition' | 'for_windows' | 'clear_windows' | 'cooldown_s'>> = {
  bare: { condition: { op: '>', value: 100 } as any, for_windows: 1, clear_windows: 1, cooldown_s: 0 },
  hyst: { condition: { op: '>', value: 100, clear_value: 90 } as any, for_windows: 1, clear_windows: 1, cooldown_s: 0 },
  for2: { condition: { op: '>', value: 100 } as any, for_windows: 2, clear_windows: 2, cooldown_s: 0 },
  full: { condition: { op: '>', value: 100, clear_value: 90 } as any, for_windows: 2, clear_windows: 2, cooldown_s: 600 },
};

function mulberry32(a: number) {
  return () => {
    a |= 0; a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
export const series = (seed: number) => { const r = mulberry32(seed); return Array.from({ length: WINDOWS }, () => 85 + Math.floor(r() * 31)); };

const agg = (tenant: string, type: string, i: number, src: number, cnt: number, wm: number): Agg => {
  const start = T0 + i * MIN;
  return { tenant_id: tenant, type, window: '1m', window_start: start, window_end: start + MIN, src_partition: src, cnt, value_cnt: cnt, sum_value: cnt, min_value: 1, max_value: 1, max_received_at: start + 1_000, contributions: cnt, version: 2 * cnt + 1, is_final: true, kind: 'final', watermark_ms: wm, emitted_at: Date.now(), processor_id: 'r9' };
};

/** Finals of the series split over two source partitions, then a probe on every partition (moves the watermark). */
function stream(tenant: string, s: number[]): Placed[] {
  const out: Placed[] = [];
  s.forEach((v, i) => {
    const end = T0 + (i + 1) * MIN;
    const a = Math.ceil(v / 2);
    out.push({ partition: 0, record: agg(tenant, TYPE, i, 0, a, end) }, { partition: 1, record: agg(tenant, TYPE, i, 1, v - a, end) });
    for (let p = 0; p < PARTITIONS; p++) out.push({ partition: p, record: agg(PROBE, 'probe', i, p, 1, end) });
  });
  return out;
}

function golden(rules: { id: string; def: RuleDefinition }[], s: number[]): Row[] {
  const ws = s.map((cnt, i) => ({ window_start: T0 + i * MIN, window_end: T0 + (i + 1) * MIN, totals: { cnt, value_cnt: cnt, sum_value: cnt, min_value: 1, max_value: 1 } as WindowTotals }));
  const out: Row[] = [];
  for (const r of rules) {
    const er: EvalRule = { rule_id: r.id, metric: r.def.metric, condition: r.def.condition, for_windows: r.def.for_windows, clear_windows: r.def.clear_windows, cooldown_s: r.def.cooldown_s };
    for (const t of run(er, ws).transitions) out.push({ rule_id: t.rule_id, alert_id: t.alert_id, seq: t.seq, transition: t.transition, window_start: t.window_start, reason: null });
  }
  return sortRows(out);
}

const key = (rs: Row[]) => JSON.stringify(rs.map(({ reason: _r, ...x }) => x));
const count = (rs: Row[], t: string) => rs.filter((r) => r.transition === t).length;
const isAction = (r: Row) => r.transition === 'FIRING' || r.transition === 'RESOLVED';

async function published(l: RulesLane): Promise<number> {
  return (await withAdmin((a) => a.fetchTopicOffsets(l.actionsTopic))).reduce((s: number, p: any) => s + Number(p.high), 0);
}
async function dupActionKeys(l: RulesLane): Promise<number> {
  const r = await l.lane.pool.query('SELECT count(*)::int - count(DISTINCT idempotency_key)::int AS d FROM actions WHERE tenant_id = $1', [l.tenant]);
  return r.rows[0].d;
}
async function waitDone(engine: NodeProcess, timeoutMs = 90_000) {
  const until = Date.now() + timeoutMs;
  while (Date.now() < until) {
    const s = await stats(engine).catch(() => null);
    if (s?.eval_watermark_ms >= LAST_END && s.open_windows === 0) return true;
    await sleep(300);
  }
  return false;
}
async function waitPublished(l: RulesLane, n: number, timeoutMs = 20_000) {
  const until = Date.now() + timeoutMs;
  let p = await published(l);
  while (Date.now() < until && p < n) { await sleep(200); p = await published(l); }
  return p;
}

/** One row per rule plus an "all" row, from the transitions now in the database. */
async function report(l: RulesLane, seed: number, scenario: string, want: Row[], extra: Record<string, number | string>, t0: number) {
  const got = await l.transitions();
  const actions = await l.actions();
  const base = { ts: new Date().toISOString(), seed, scenario, windows: WINDOWS, secs: ((Date.now() - t0) / 1000).toFixed(1), ...extra };
  for (const r of l.rules) {
    const g = got.filter((x) => x.rule_id === r.id);
    const w = want.filter((x) => x.rule_id === r.id);
    emit({ ...base, rule: r.def.name, pending: count(g, 'PENDING'), cancelled: count(g, 'PENDING_CANCELLED'), firing: count(g, 'FIRING'), resolved: count(g, 'RESOLVED'), transitions: g.length, actions: actions.filter((a) => a.rule_id === r.id).length, golden_transitions: w.length, golden_actions: w.filter(isAction).length, match: key(g) === key(w) });
  }
  emit({ ...base, rule: 'all', pending: count(got, 'PENDING'), cancelled: count(got, 'PENDING_CANCELLED'), firing: count(got, 'FIRING'), resolved: count(got, 'RESOLVED'), transitions: got.length, actions: actions.length, golden_transitions: want.length, golden_actions: want.filter(isAction).length, match: key(got) === key(want), dup_action_keys: await dupActionKeys(l) });
}

const engineEnv = { PORT, ACTION_RATE_LIMIT_ENABLED: 'false' };

describe('R9 rule engine duplicates and flapping', () => {
  for (const seed of SEEDS) {
    it(`seed ${seed}`, { timeout: 900_000 }, async () => {
      const l = await RulesLane.create();
      try {
        for (const [name, v] of Object.entries(VARIANTS)) {
          await l.addRule({ name, metric: 'count', event_type: TYPE, window: '1m', ...v, action: { type: 'webhook', endpoint_id: l.endpointId }, severity: 'warning' });
        }
        const s = series(seed);
        const want = golden(l.rules, s);
        await produce(l.topic, stream(l.tenant, s));
        const wantActions = want.filter(isAction).length;

        if (SCENARIOS.includes('flap')) {
          const t0 = Date.now();
          const e = l.engine(`r9-flap-${randomUUID().slice(0, 6)}`, engineEnv);
          await waitDone(e);
          await l.waitTransitions(want, 30_000);
          const pub = await waitPublished(l, wantActions);
          await l.stopEngines();
          await report(l, seed, 'flap', want, { published: pub }, t0);
        }

        if (SCENARIOS.includes('replay')) {
          const t0 = Date.now();
          const pubBefore = await published(l);
          const actBefore = (await l.actions()).length;
          await l.resetOffsets();
          const e = l.engine(`r9-replay-${randomUUID().slice(0, 6)}`, engineEnv);
          await waitDone(e);
          await sleep(1_500);
          const dup = await metricSeries(e, 'ep_rule_suppressed_total', 'reason="duplicate"');
          const newT = await metricValue(e, 'ep_rule_transitions_total');
          await l.stopEngines();
          await sleep(1_000);
          await report(l, seed, 'replay', want, { suppressed_dup: dup, published: (await published(l)) - pubBefore, committed_at_crash: `new_transitions=${newT};new_actions=${(await l.actions()).length - actBefore}` }, t0);
        }

        if (SCENARIOS.includes('crash')) {
          for (const point of CRASH_POINTS.filter((p) => p.component === 'rule-engine')) {
            const t0 = Date.now();
            await l.resetEngineState();
            const pubBefore = await published(l);
            const lock = `r9-crash-${randomUUID().slice(0, 6)}`;
            const crashing = l.engine(lock, { ...engineEnv, DEBUG_FAULTS: 'true', FAULTS: `${point.name}@2` });
            await Promise.race([crashing.exited, sleep(60_000)]);
            const atCrash = (await l.transitions()).length;
            l.engine(lock, engineEnv);
            await l.waitTransitions(want, 60_000);
            const pub = await waitPublished(l, pubBefore + wantActions);
            await l.stopEngines();
            await report(l, seed, `crash:${point.name.replace('rule-engine:', '')}`, want, { committed_at_crash: atCrash, published: pub - pubBefore }, t0);
          }
        }
      } finally {
        await l.cleanup();
      }
    });
  }
});
