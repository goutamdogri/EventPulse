// W8 "Duplicates in ClickHouse", Path B half: started by loadtests/k6/stage-4/W8/run.sh (PHASES contains proc) through
// vitest.config.w8.ts (vitest only because it resolves the suite's helpers; nothing here is a pass/fail test).
//
// Every run builds the Stage 4 pipeline on throw-away topics (tests/stream/src/pipeline.ts): a processor and a sink
// with roles raw + agg, so the raw rows reach the test events_raw (and through its materialized views, Path A) and
// the processor's records reach agg_* (Path B). The stream is PROC_EVENTS events over one hour of event time plus
// PROC_DUP_PCT % true duplicates (same id, same content, re-sent a few positions later: withDuplicates), keyed by
// event id, so a copy lands on the same partition as its original. Variants: PROCESSOR_DEDUP=true / false.
//
// Per run it compares total counts per window spec: the SQL reference (events_raw FINAL: one row per event), Path A
// (the views: every row that reached events_raw) and Path B (the processor's aggregates).
import { appendFileSync, existsSync, mkdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { RANGE, WINDOWS, pipeline, streamEvents, withDuplicates } from '../src/pipeline.js';
import type { Pipeline } from '../src/pipeline.js';
import { metricValue, produceGolden, sleep } from '../src/processes.js';

const env = process.env;
const num = (k: string, d: number) => (env[k] === undefined || env[k] === '' ? d : Number(env[k]));
const OUT = env.W8_OUT ?? '';
const REPS = num('REPS', 3);
const EVENTS = num('PROC_EVENTS', 20000);
const DUP = num('PROC_DUP_PCT', 10) / 100;
const METRICS_PORT = env.METRICS_PORT || '8042';
const VARIANTS = ['true', 'false'];

const cells: { run: number; rep: number; dedup: string }[] = [];
for (let rep = 1; rep <= REPS; rep++) for (const d of rep % 2 ? VARIANTS : [...VARIANTS].reverse()) cells.push({ run: cells.length + 1, rep, dedup: d });

const short = (w: string) => (w === '5m_s1m' ? '5m' : w);
const COLS = [
  'run', 'rep', 'dedup', 'status', 'events', 'duplicates', 'sent', 'raw_rows', 'raw_final', 'proc_duplicates_skipped',
  ...WINDOWS.flatMap((w) => [`ref_${short(w)}`, `a_${short(w)}`, `b_${short(w)}`, `a_minus_ref_${short(w)}`, `b_minus_ref_${short(w)}`]),
];
const RUNS_COLS = ['run', 'rep', 'dedup', 'start_epoch', 'end_epoch', 'status'];
const fmt = (v: unknown) => (v === undefined || v === null ? '' : String(v));
const row = (cols: string[], o: Record<string, unknown>) => `${cols.map((c) => fmt(o[c])).join('\t')}\n`;

beforeAll(() => {
  if (!OUT) throw new Error('W8_OUT is not set (run loadtests/k6/stage-4/W8/run.sh)');
  mkdirSync(OUT, { recursive: true });
  if (!existsSync(join(OUT, 'summary.tsv'))) writeFileSync(join(OUT, 'summary.tsv'), `${COLS.join('\t')}\n`);
  if (!existsSync(join(OUT, 'proc_runs.tsv'))) writeFileSync(join(OUT, 'proc_runs.tsv'), `${RUNS_COLS.join('\t')}\n`);
});

describe('W8 duplicates, Path B', () => {
  it.each(cells.map((c) => [`#${c.run} rep ${c.rep} PROCESSOR_DEDUP=${c.dedup}`, c] as const))('%s', async (_n, c) => {
    const r: Record<string, unknown> = { run: c.run, rep: c.rep, dedup: c.dedup };
    const start = Math.floor(Date.now() / 1000);
    let p: Pipeline | undefined;
    try {
      p = await pipeline({ tag: 'w8', processorEnv: { PROCESSOR_DEDUP: c.dedup, METRICS_PORT } });
      const { stream, duplicates } = withDuplicates(streamEvents(p.tenant, EVENTS, '2026-11-28T00:00:00Z', 3600, 800 + c.rep), DUP, 900 + c.rep);
      r.events = EVENTS;
      r.duplicates = duplicates.length;
      r.sent = stream.length;
      await produceGolden(p.topics.src, stream);
      // with dedup a copy is skipped (not merged); without it every copy is merged
      await p.settle(c.dedup === 'true' ? EVENTS : stream.length);
      r.proc_duplicates_skipped = metricValue(await p.proc.metrics(), 'ep_processor_duplicates_total');
      const raw = await p.ch.query<{ n: string; f: string }>(
        'SELECT (SELECT count() FROM events_raw WHERE tenant_id = {t:String}) AS n, (SELECT count() FROM events_raw FINAL WHERE tenant_id = {t:String}) AS f',
        { t: p.tenant },
      );
      r.raw_rows = Number(raw[0]?.n ?? 0);
      r.raw_final = Number(raw[0]?.f ?? 0);
      for (const w of WINDOWS) {
        const ref = await p.totals('reference', w, RANGE);
        const a = await p.totals('path-a', w, RANGE);
        const b = await p.totals('path-b', w, RANGE);
        r[`ref_${short(w)}`] = ref;
        r[`a_${short(w)}`] = a;
        r[`b_${short(w)}`] = b;
        r[`a_minus_ref_${short(w)}`] = a - ref;
        r[`b_minus_ref_${short(w)}`] = b - ref;
      }
      r.status = 'OK';
    } catch (e) {
      r.status = 'ERROR';
      r.error = (e as Error).message.slice(0, 2000);
      r.log = p?.proc.log.join('').slice(-4000);
    } finally {
      await p?.close().catch(() => undefined);
    }
    appendFileSync(join(OUT, 'summary.tsv'), row(COLS, r));
    appendFileSync(join(OUT, 'proc_runs.tsv'), row(RUNS_COLS, { ...r, start_epoch: start, end_epoch: Math.floor(Date.now() / 1000) }));
    appendFileSync(join(OUT, 'runs.jsonl'), `${JSON.stringify(r)}\n`);
    console.log(`[w8] #${c.run} dedup=${c.dedup}: ${r.status} dups=${fmt(r.duplicates)} raw=${fmt(r.raw_rows)}/${fmt(r.raw_final)} 1m ref/A/B=${fmt(r.ref_1m)}/${fmt(r.a_1m)}/${fmt(r.b_1m)}`);
    await sleep(3000);
  });
});
