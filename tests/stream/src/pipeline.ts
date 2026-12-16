// The whole Stage 4 pipeline for the idempotence e2e tests (S4-F6), on throw-away topics and groups:
//
//   source topic --sink-clickhouse raw--> events_raw (+ Path A views)
//                --processor (dedup)----> aggregate topic --sink-clickhouse agg--> agg_1m / agg_1h / agg_5m_s1m
//
// One sink process runs both roles. Each test has its own tenant in the shared ClickHouse test database.
import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import { promisify } from 'node:util';
import { compareAggs, fetchAggregates } from '@eventpulse/agg-queries';
import type { AggRow, AggSource } from '@eventpulse/agg-queries';
import { Ch, loadChConfig } from '@eventpulse/clickhouse';
import { mulberry32, seededUuid } from './fixtures.js';
import type { GoldenEvent } from './golden.js';
import { createTopic, deleteTopic, fullyCommitted, processedEvents, spawnChSink, spawnProcessor, waitChSinkReady, waitFor, waitProcessorReady } from './processes.js';
import type { ChSinkProcess, ProcessorProcess } from './processes.js';

export const WINDOWS = ['1m', '1h', '5m_s1m'] as const;

/** n events over [fromIso, fromIso + spanSec), slightly out of order (within OUT_OF_ORDERNESS), 4 types, values k/4. */
export function streamEvents(tenant: string, n: number, fromIso: string, spanSec: number, seed = 7): GoldenEvent[] {
  const rand = mulberry32(seed);
  const t0 = Date.parse(fromIso);
  const out: GoldenEvent[] = [];
  for (let i = 0; i < n; i++) {
    const base = t0 + Math.floor((i / n) * spanSec * 1000);
    const t = Math.max(t0, base - Math.floor(rand() * 5_000)); // up to 5 s behind the stream: never late
    const noValue = rand() < 0.1;
    out.push({
      event_id: seededUuid(rand),
      tenant_id: tenant,
      type: ['click', 'view', 'buy', 'scroll'][Math.floor(rand() * 4)],
      occurred_at: new Date(t).toISOString(),
      received_at: new Date(t + 300).toISOString(),
      payload: noValue ? { note: 'x' } : { value: Math.floor(rand() * 40) / 4 },
    });
  }
  return out;
}

/** The stream with a copy of `fraction` of its events re-sent `lag` positions later (true duplicates: same id, same content). */
export function withDuplicates(events: GoldenEvent[], fraction: number, seed = 11, lag = 7): { stream: GoldenEvent[]; duplicates: GoldenEvent[] } {
  const rand = mulberry32(seed);
  const stream: GoldenEvent[] = [];
  const duplicates: GoldenEvent[] = [];
  const later = new Map<number, GoldenEvent[]>();
  events.forEach((e, i) => {
    stream.push(e, ...(later.get(i) ?? []));
    later.delete(i);
    if (rand() < fraction) {
      duplicates.push(e);
      later.set(i + lag, [...(later.get(i + lag) ?? []), e]);
    }
  });
  for (const rest of later.values()) stream.push(...rest);
  return { stream, duplicates };
}

export interface Pipeline {
  id: string;
  tenant: string;
  topics: { src: string; late: string; agg: string; dlq: string };
  groups: { raw: string; agg: string; processor: string };
  sink: ChSinkProcess;
  proc: ProcessorProcess;
  ch: Ch;
  /** Start a (new) processor on the pipeline's topics; the old one must be stopped first. */
  startProcessor(env?: Record<string, string>): Promise<ProcessorProcess>;
  /** Another member of the processor group (rebalance tests); the caller stops it. */
  spawnMember(env?: Record<string, string>): Promise<ProcessorProcess>;
  /** The processor's checkpoint namespace (spawnProcessor derives it from the group). */
  processorId: string;
  /** tools/processor-reset reset: delete the processor's checkpoints (the processor must be stopped). */
  resetCheckpoints(): Promise<string>;
  /** Wait until the processor merged `merged` events, fire everything, and both sink roles have stored everything. */
  settle(merged: number): Promise<void>;
  /** reference vs another source, every window spec, over the tenant's range. */
  diffs(right?: AggSource, range?: { from: string; to: string }): Promise<Record<string, unknown[]>>;
  totals(source: AggSource, window?: string, range?: { from: string; to: string }): Promise<number>;
  close(): Promise<void>;
}

export const RANGE = { from: '2026-11-27T22:00:00Z', to: '2026-11-28T05:00:00Z' };

export async function pipeline(opts: { tag: string; partitions?: number; processorEnv?: Record<string, string>; sinkEnv?: Record<string, string> }): Promise<Pipeline> {
  const id = randomUUID().slice(0, 8);
  const tenant = `${opts.tag}_${id}`;
  const topics = { src: await createTopic(opts.partitions ?? 3), late: await createTopic(1), agg: await createTopic(3), dlq: await createTopic(1) };
  const groups = { raw: `idem-raw-${id}`, agg: `idem-agg-${id}`, processor: `idem-proc-${id}` };
  const ch = new Ch(loadChConfig(process.env, 'stream-idempotence'));
  const sink = spawnChSink({
    SINK_ROLES: 'raw,agg',
    CONSUMER_TOPIC: topics.src,
    CONSUMER_GROUP_ID: groups.raw,
    AGG_TOPIC: topics.agg,
    AGG_GROUP_ID: groups.agg,
    DLQ_TOPIC: topics.dlq,
    CH_FLUSH_INTERVAL_MS: '300',
    DEDUP_POLL_MS: '0',
    ...opts.sinkEnv, // W9: CLICKHOUSE_URL through Toxiproxy, production batch settings, a scraped METRICS_PORT
  });
  const procEnv = (env: Record<string, string> = {}) => ({
    CONSUMER_TOPIC: topics.src,
    CONSUMER_GROUP_ID: groups.processor,
    DLQ_TOPIC: topics.dlq,
    LATE_TOPIC: topics.late,
    AGG_TOPIC: topics.agg,
    EARLY_EMIT: 'false',
    ...opts.processorEnv,
    ...env,
  });
  const p: Pipeline = {
    id,
    tenant,
    topics,
    groups,
    sink,
    proc: spawnProcessor(procEnv()),
    ch,
    processorId: `t-${groups.processor}`,
    async spawnMember(env) {
      const m = spawnProcessor(procEnv(env));
      await waitProcessorReady(m);
      return m;
    },
    async resetCheckpoints() {
      const run = promisify(execFile);
      const out = await run(process.execPath, ['tools/processor-reset/src/cli.ts', 'reset', '--processor-id', p.processorId, '--force', '--processor-env', 'none'], { cwd: resolve(import.meta.dirname, '../../..'), env: process.env });
      return out.stdout;
    },
    async startProcessor(env) {
      p.proc = spawnProcessor(procEnv(env));
      await waitProcessorReady(p.proc);
      return p.proc;
    },
    async settle(merged) {
      await waitFor(async () => (await processedEvents(p.proc)) === merged, 60_000, `processor merged ${merged}`);
      const r = await fetch(`http://localhost:${p.proc.port}/debug/flush?watermark=inf`, { method: 'POST' });
      if (r.status !== 200) throw new Error(`flush: ${r.status}`);
      await waitFor(async () => (await fullyCommitted(groups.raw, topics.src)) && (await fullyCommitted(groups.agg, topics.agg)), 60_000, 'sink roles drained');
    },
    async diffs(right = 'path-b', range = RANGE) {
      const out: Record<string, unknown[]> = {};
      for (const w of WINDOWS) {
        const q = { tenant, window: w, ...range };
        out[w] = compareAggs(await fetchAggregates(ch, 'reference', q), await fetchAggregates(ch, right, q), { tolerance: 1e-9 }).diffs;
      }
      return out;
    },
    async totals(source, window = '1m', range = RANGE) {
      return (await fetchAggregates(ch, source, { tenant, window, ...range })).reduce((s: number, r: AggRow) => s + r.cnt, 0);
    },
    async close() {
      for (const x of [p.proc, sink]) {
        if (x.proc.exitCode === null && x.proc.signalCode === null) x.proc.kill('SIGKILL');
        await x.exited;
      }
      for (const t of Object.values(topics)) await deleteTopic(t);
      await ch.close();
    },
  };
  await Promise.all([waitChSinkReady(sink), waitProcessorReady(p.proc)]);
  return p;
}

export const noDiffs = Object.fromEntries(WINDOWS.map((w) => [w, []]));
