// S6-F7 (step 7b) golden test WITH SALTING: the Stage 4 golden log with one hot tenant carrying 80 % of the events,
// salted over K buckets (key tenant:bucket, packages/kafka-config saltBucket) on an 8-partition events topic, run
// through the REAL raw sink, processor (dedup on) and aggregate sink. For every K:
//
//   - Path B (processor partials, merged over src_partition) equals the SQL reference over events_raw FINAL, for every
//     (tenant, type, window), exactly; Path A (materialized views over events_raw) equals the unsalted run's Path A:
//     Kafka keys do not touch it (it counts re-sent copies, Stage 4, so it is not compared with the reference here)
//   - duplicates in the log (same event_id re-sent) are counted once (same bucket -> same partition -> processor dedup)
//   - the rule engine's own Assembler + EvalWatermark + Evaluator, fed the aggregates.out records partition by
//     partition, fire exactly the transitions of the unsalted run (no partial arrives after its window was closed)
//
// The fixture is the golden log sorted by occurred_at (the shuffled order of the Stage 4 test would make every window
// late-updated many times; the rule engine evaluates a window once, so its transitions would depend on timing even
// without salting). Out-of-order handling is the Stage 4 golden test's job.
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { compareAggs, fetchAggregates } from '@eventpulse/agg-queries';
import { saltBucket } from '@eventpulse/kafka-config';
import { WINDOW_SPECS } from '@eventpulse/windowing';
import { Assembler, EvalWatermark } from '../../../services/rule-engine/src/assembler.js';
import type { AggregateRecord } from '../../../services/rule-engine/src/assembler.js';
import { Evaluator } from '../../../services/rule-engine/src/evaluator.js';
import type { LoadedRule, TenantTransition } from '../../../services/rule-engine/src/evaluator.js';
import { loadGolden, naiveAggregate } from '../src/golden.js';
import type { GoldenEvent } from '../src/golden.js';
import { WINDOWS, pipeline, withDuplicates } from '../src/pipeline.js';
import { aggregateReader, fullyCommitted, metricValue, processedEvents, produceGolden, readTopic, waitFor, withAdmin } from '../src/processes.js';

const PARTITIONS = 8;
const GRACE_MS = 5_000; // RULE_EVAL_GRACE_MS default
const RANGE = { from: '2026-11-27T22:00:00Z', to: '2026-11-28T03:00:00Z' };
// S10 writes its repeats elsewhere (GOLDEN_SALTED_REPORT); the default is the step 7b report
const REPORT = process.env.GOLDEN_SALTED_REPORT ? resolve(process.env.GOLDEN_SALTED_REPORT) : resolve(import.meta.dirname, '../../../docs/generated/golden-salted.json');
const BASE = { hot: 'golden_acme', normal: ['golden_globex', 'golden|pipe'] };

/** The golden log, sorted, with BASE.hot carrying 80 % of the events (every i % 10 < 8), the rest on two tenants. */
function fixture(): GoldenEvent[] {
  const sorted = [...loadGolden()].sort((a, b) => a.occurred_at.localeCompare(b.occurred_at) || a.event_id.localeCompare(b.event_id));
  return sorted.map((e, i) => ({ ...e, tenant_id: i % 10 < 8 ? BASE.hot : BASE.normal[i % 2] }));
}
const BASE_EVENTS = fixture();
const { stream: BASE_STREAM, duplicates: BASE_DUPLICATES } = withDuplicates(BASE_EVENTS, 0.03);

/** Median of the non-empty per-window metric of (tenant, type, window) in the fixture: a threshold that is crossed. */
function median(tenant: string, type: string, window: keyof typeof WINDOW_SPECS, metric: 'cnt' | 'sum'): number {
  const rows = naiveAggregate(BASE_EVENTS, [WINDOW_SPECS[window]]).filter((r) => r.tenantId === tenant && r.type === type);
  const v = rows.map((r) => r[metric]).sort((a, b) => a - b);
  return v[Math.floor(v.length / 2)];
}

/** Rules on the hot tenant and on a normal one: thresholds, a sliding window, absence. Ids stable across runs. */
function rules(rename: (t: string) => string): LoadedRule[] {
  const def = (o: Partial<LoadedRule['def']>): LoadedRule['def'] => ({ name: 'golden', metric: 'count', event_type: 'click', window: '1m', condition: { op: '>', value: 0, clear_value: 0 }, for_windows: 1, clear_windows: 1, cooldown_s: 0, action: { type: 'webhook', endpoint_id: 'e_golden' }, severity: 'warning', ...o });
  const hc = median(BASE.hot, 'click', '1m', 'cnt');
  const hp = median(BASE.hot, 'purchase', '5m_s1m', 'sum');
  const nv = median(BASE.normal[0], 'page.view', '1h', 'cnt');
  return [
    { rule_id: 'r_hot_click_1m', tenant_id: rename(BASE.hot), version: 1, def: def({ condition: { op: '>', value: hc, clear_value: hc } }) },
    { rule_id: 'r_hot_click_1m_for2', tenant_id: rename(BASE.hot), version: 1, def: def({ condition: { op: '>=', value: hc, clear_value: hc }, for_windows: 2, clear_windows: 2 }) },
    { rule_id: 'r_hot_purchase_sum_5m', tenant_id: rename(BASE.hot), version: 1, def: def({ metric: 'sum', event_type: 'purchase', window: '5m_s1m', condition: { op: '>', value: hp, clear_value: hp } }) },
    { rule_id: 'r_normal_view_1h', tenant_id: rename(BASE.normal[0]), version: 1, def: def({ event_type: 'page.view', window: '1h', condition: { op: '>=', value: nv, clear_value: nv } }) },
    { rule_id: 'r_normal_signup_absent', tenant_id: rename(BASE.normal[1]), version: 1, def: def({ event_type: 'signup', condition: { op: 'absent' }, for_windows: 2, clear_windows: 1 }) },
  ];
}

const norm = (r: any): AggregateRecord => {
  const n = (v: unknown) => (v === null || v === undefined ? null : Number(v));
  return { ...r, window_start: Number(r.window_start), window_end: Number(r.window_end), cnt: Number(r.cnt), value_cnt: Number(r.value_cnt), sum_value: Number(r.sum_value), min_value: n(r.min_value), max_value: n(r.max_value), version: Number(r.version), watermark_ms: n(r.watermark_ms), emitted_at: Number(r.emitted_at) };
};

/**
 * The aggregates.out records through the rule engine's own pieces, as engine.ts drives them: per record add + seen,
 * a tick every few records (evaluate closed windows, commit, retire), a last tick past every window. Partitions are
 * interleaved round-robin; each partition's own order is kept.
 */
function evaluate(records: { partition: number; offset: string; value: AggregateRecord }[], rs: LoadedRule[], aggPartitions: number) {
  const asm = new Assembler();
  const wm = new EvalWatermark(Number.POSITIVE_INFINITY);
  const ev = new Evaluator(GRACE_MS);
  for (const r of rs) ev.upsert(r);
  const byPart = new Map<number, typeof records>();
  for (let p = 0; p < aggPartitions; p++) byPart.set(p, []);
  for (const r of records) byPart.get(r.partition)!.push(r);
  for (const [p, rows] of byPart) {
    rows.sort((a, b) => Number(a.offset) - Number(b.offset));
    wm.assign(p, 0, rows.length === 0);
  }
  const transitions: TenantTransition[] = [];
  const outcomes: Record<string, number> = {};
  const partials: number[] = [];
  const tick = (w: number | null) => {
    if (w === null) return;
    const res = ev.tick(asm, w);
    ev.commit(res);
    transitions.push(...res.transitions);
    asm.retire(ev.closedForRetire(w), (x) => partials.push(x.partials));
  };
  const queues = [...byPart.values()];
  let n = 0;
  for (let i = 0; queues.some((q) => i < q.length); i++) {
    for (const q of queues) {
      const r = q[i];
      if (!r) continue;
      const o = asm.add(r.value, r.partition, BigInt(r.offset));
      outcomes[o] = (outcomes[o] ?? 0) + 1;
      wm.seen(r.partition, r.value.watermark_ms, 0);
      if (++n % 25 === 0) tick(wm.value(0));
    }
  }
  tick(Math.max(...records.map((r) => r.value.window_end)) + GRACE_MS);
  return { transitions, outcomes, partials };
}

const key = (t: TenantTransition) => `${t.rule_id} ${t.transition} ${t.seq} ${new Date(t.window_start).toISOString()} ${t.value}`;

const report: Record<string, unknown> = {
  caveat: 'Single machine: every Kafka broker, ClickHouse and Postgres instance runs on one host (PRD section 2). Numbers show behaviour, not production capacity.',
  generated_at: new Date().toISOString(),
  fixture: { events: BASE_EVENTS.length, duplicates_resent: BASE_DUPLICATES.length, hot_share: BASE_EVENTS.filter((e) => e.tenant_id === BASE.hot).length / BASE_EVENTS.length, partitions: PARTITIONS },
  runs: {} as Record<string, unknown>,
};
let baseline: string[] | null = null;
const baselinePathA = new Map<string, Awaited<ReturnType<typeof fetchAggregates>>>();

afterAll(() => {
  mkdirSync(dirname(REPORT), { recursive: true });
  writeFileSync(REPORT, `${JSON.stringify(report, null, 2)}\n`);
});

describe('[G30.golden-salted] golden log with a hot tenant at 80 %, salted over K buckets', () => {
  it.each([0, 1, 4, 8, 16])('K = %i (0 = unsalted, the baseline): Path B equals the reference; Path A and the rule transitions equal the unsalted run', async (k) => {
    const p = await pipeline({ tag: `salted${k}`, partitions: PARTITIONS });
    try {
      const rename = (t: string) => `${t}_${p.id}`;
      const events = BASE_STREAM.map((e) => ({ ...e, tenant_id: rename(e.tenant_id) }));
      const hot = rename(BASE.hot);
      const tenants = [hot, ...BASE.normal.map(rename)];
      await produceGolden(p.topics.src, events, 'tenant', k > 0 ? { [hot]: k } : {});

      // every original once; the re-sent copies are skipped by the processor's dedup (same bucket, same partition)
      await waitFor(async () => (await processedEvents(p.proc)) === BASE_EVENTS.length, 90_000, `processor merged ${BASE_EVENTS.length}`);
      const before = await p.proc.metrics();
      const r = await fetch(`http://localhost:${p.proc.port}/debug/flush?watermark=inf`, { method: 'POST' });
      expect(r.status).toBe(200);
      await waitFor(async () => (await fullyCommitted(p.groups.raw, p.topics.src)) && (await fullyCommitted(p.groups.agg, p.topics.agg)), 60_000, 'sink roles drained');

      // the hot tenant's events are on min(K distinct keys) partitions; normal tenants on one each
      const hotKeys = new Set(BASE_EVENTS.filter((e) => e.tenant_id === BASE.hot).map((e) => (k > 1 ? saltBucket(e.event_id, k) : 0)));
      expect(hotKeys.size).toBe(Math.max(1, k));

      // Path B (merged partials) vs the reference, every tenant and window, exactly. Path A (materialized views on
      // events_raw INSERTs) counts every copy of a re-sent event (Stage 4: duplicates.e2e-spec), so it is compared with
      // the unsalted run's Path A instead: equal rows whatever K = Kafka keys do not touch it.
      const diffs: Record<string, number> = {};
      let pathATotal = 0;
      for (const t of tenants) {
        for (const w of WINDOWS) {
          const q = { tenant: t, window: w, ...RANGE };
          const ref = await fetchAggregates(p.ch, 'reference', q);
          expect(ref.length, `${t} ${w} has windows`).toBeGreaterThan(0);
          const d = compareAggs(ref, await fetchAggregates(p.ch, 'path-b', q), { tolerance: 1e-9 }).diffs;
          expect(d, `path-b ${t} ${w}`).toEqual([]);
          diffs[`path-b ${w}`] = (diffs[`path-b ${w}`] ?? 0) + d.length;
          const a = await fetchAggregates(p.ch, 'path-a', q);
          if (w === '1m') pathATotal += a.reduce((s2, x) => s2 + x.cnt, 0);
          const base = t.slice(0, -(p.id.length + 1));
          const id = `${base} ${w}`;
          if (k === 0) baselinePathA.set(id, a);
          else {
            const da = compareAggs(baselinePathA.get(id)!, a, { tolerance: 1e-9 }).diffs;
            expect(da, `path-a ${t} ${w} vs the unsalted run`).toEqual([]);
            diffs[`path-a-vs-unsalted ${w}`] = (diffs[`path-a-vs-unsalted ${w}`] ?? 0) + da.length;
          }
        }
      }
      expect(pathATotal).toBe(BASE_STREAM.length); // every copy, as in Stage 4
      // duplicates counted once: the reference (events_raw FINAL) holds each event once, and Path B equals it
      let refTotal = 0;
      for (const t of tenants) refTotal += (await fetchAggregates(p.ch, 'reference', { tenant: t, window: '1m', ...RANGE })).reduce((s, x) => s + x.cnt, 0);
      expect(refTotal).toBe(BASE_EVENTS.length);
      const dups = metricValue(before, 'ep_processor_duplicates_total');
      expect(dups).toBe(BASE_DUPLICATES.length);

      // the rule engine on the aggregates.out records
      const decode = await aggregateReader();
      const ends = await withAdmin((a) => a.fetchTopicOffsets(p.topics.agg));
      const total = ends.reduce((s: number, o: any) => s + Number(o.high), 0);
      const raw = await readTopic(p.topics.agg, 30_000, (rs) => rs.length >= total);
      expect(raw).toHaveLength(total);
      const recs = raw.map((x) => ({ partition: x.partition, offset: x.offset, value: norm(decode(x.value!)) }));
      const hotWindows = new Map<string, Set<number>>();
      for (const x of recs) if (x.value.tenant_id === hot) hotWindows.set(`${x.value.type}|${x.value.window}|${x.value.window_start}`, (hotWindows.get(`${x.value.type}|${x.value.window}|${x.value.window_start}`) ?? new Set()).add(x.value.src_partition));
      const res = evaluate(recs, rules(rename), ends.length);
      expect(res.outcomes.late ?? 0).toBe(0); // no partial arrived after its window was evaluated
      // per rule, in order (the order ACROSS rules depends on which tick closed a window, not on the data)
      const got = res.transitions.map((t, i) => ({ t, i })).sort((a, b) => a.t.rule_id.localeCompare(b.t.rule_id) || a.i - b.i).map((x) => key(x.t));
      expect(got.length).toBeGreaterThan(0);
      if (k === 0) baseline = got;
      else expect(got).toEqual(baseline);

      const partialsPerHotWindow = [...hotWindows.values()].map((s) => s.size);
      (report.runs as Record<string, unknown>)[k === 0 ? 'unsalted' : `k${k}`] = {
        hot_bucket_keys: hotKeys.size,
        diffs,
        duplicates_skipped_by_processor: dups,
        aggregate_records: total,
        hot_partials_per_window: { max: Math.max(...partialsPerHotWindow), mean: +(partialsPerHotWindow.reduce((a, b) => a + b, 0) / partialsPerHotWindow.length).toFixed(2) },
        processor_state_entries_before_flush: metricValue(before, 'ep_processor_state_entries'),
        processor_state_bytes_estimate_before_flush: metricValue(before, 'ep_processor_state_bytes_estimate'),
        processor_checkpoint_bytes: metricValue(before, 'ep_processor_checkpoint_size_bytes'),
        partitions_with_events: new Set(raw.map((x) => x.value && norm(decode(x.value)).src_partition)).size,
        transitions: got.length,
        assembler_outcomes: res.outcomes,
      };
    } finally {
      await p.close();
    }
  });
});
