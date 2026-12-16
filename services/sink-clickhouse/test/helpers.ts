// e2e helpers for sink-clickhouse: run the sink as a real child process (so it can be SIGKILLed), each test with its
// own throw-away topic, group and tenant. Topic/produce/offset helpers: process-helpers.ts (also used by
// tests/correctness).
import { spawn } from 'node:child_process';
import type { ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import { Ch, assertIdentifier, loadChConfig } from '@eventpulse/clickhouse';
import { createKafka, encodeEvent, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import { RecordSerde, RegistryClient, SUBJECT_AGGREGATES_OUT, latestSchema } from '@eventpulse/schema';
import type { AggregateRecordV1 } from '../src/agg/decoder.js';

export * from './process-helpers.js';
import { sleep, waitFor } from './process-helpers.js';

let nextPort = 18900 + Math.floor(Math.random() * 400);

export interface ChSinkProcess {
  proc: ChildProcess;
  port: number;
  log: string[];
  exited: Promise<{ code: number | null; signal: NodeJS.Signals | null }>;
  stats(): Promise<any>;
  metrics(): Promise<string>;
  stop(): Promise<{ code: number | null; signal: NodeJS.Signals | null }>;
}

/** Starts `node dist/main.js` (pretest:e2e builds it). */
export function spawnChSink(env: Record<string, string>): ChSinkProcess {
  // A fixed METRICS_PORT (W6, W9: one Prometheus scrapes) wins over the next free test port, so that `port` (used by
  // waitChSinkReady, stats and metrics) is the port the sink really listens on.
  const port = env.METRICS_PORT ? Number(env.METRICS_PORT) : nextPort++;
  const log: string[] = [];
  const proc = spawn(process.execPath, ['dist/main.js'], {
    cwd: resolve(import.meta.dirname, '..'),
    // SINK_ROLES=raw unless a test asks for more: the other roles would consume the REAL events.late topic.
    env: { ...process.env, LOG_ENABLED: 'true', KAFKA_LOG_LEVEL: 'error', CONSUMER_FROM_BEGINNING: 'true', LAG_POLL_MS: '1000', SINK_ROLES: 'raw', METRICS_PORT: String(port), ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  proc.stdout!.on('data', (d) => log.push(String(d)));
  proc.stderr!.on('data', (d) => log.push(String(d)));
  const exited = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((r) => proc.once('exit', (code, signal) => r({ code, signal })));
  return {
    proc,
    port,
    log,
    exited,
    stats: async () => (await fetch(`http://localhost:${port}/debug/stats`)).json(),
    metrics: async () => (await fetch(`http://localhost:${port}/metrics`)).text(),
    stop: async () => {
      if (proc.exitCode === null && proc.signalCode === null) proc.kill('SIGTERM');
      return exited;
    },
  };
}

export async function waitChSinkReady(p: ChSinkProcess, timeoutMs = 60_000) {
  await waitFor(async () => {
    try {
      return (await fetch(`http://localhost:${p.port}/readyz`)).ok;
    } catch {
      return false;
    }
  }, timeoutMs, `sink-clickhouse on :${p.port} to be ready\n${p.log.join('').slice(-3000)}`);
}

/** Value of a Prometheus sample (sum over label sets matching `labels`). */
export function metricValue(text: string, name: string, labels: Record<string, string> = {}): number {
  let sum = 0;
  for (const line of text.split('\n')) {
    if (!line.startsWith(name)) continue;
    const m = /^([a-z_]+)(\{([^}]*)\})? (\S+)$/.exec(line);
    if (!m || m[1] !== name) continue;
    const ls = Object.fromEntries((m[3] ?? '').split(',').filter(Boolean).map((kv) => kv.split('=').map((x) => x.replace(/"/g, '')) as [string, string]));
    if (Object.entries(labels).every(([k, v]) => ls[k] === v)) sum += Number(m[4]);
  }
  return sum;
}

/** Read-side probe of the ClickHouse TEST database. */
export class ChProbe {
  readonly ch = new Ch(loadChConfig(process.env, 'sink-clickhouse-e2e'));

  /** Rows as stored (duplicates not merged yet included). */
  async count(tenant: string): Promise<number> {
    const r = await this.ch.query<{ n: string }>('SELECT count() AS n FROM events_raw WHERE tenant_id = {tenant:String}', { tenant });
    return Number(r[0].n);
  }

  /** Rows as a correct query sees them (FINAL: duplicates collapsed). */
  async countFinal(tenant: string): Promise<number> {
    const r = await this.ch.query<{ n: string }>('SELECT count() AS n FROM events_raw FINAL WHERE tenant_id = {tenant:String}', { tenant });
    return Number(r[0].n);
  }

  async distinctIds(tenant: string): Promise<number> {
    const r = await this.ch.query<{ n: string }>('SELECT uniqExact(event_id) AS n FROM events_raw WHERE tenant_id = {tenant:String}', { tenant });
    return Number(r[0].n);
  }

  async rows(tenant: string): Promise<any[]> {
    return this.ch.query('SELECT * FROM events_raw FINAL WHERE tenant_id = {tenant:String} ORDER BY kafka_partition, kafka_offset', { tenant });
  }

  async optimize() {
    await this.ch.command('OPTIMIZE TABLE events_raw FINAL');
  }

  close() {
    return this.ch.close();
  }
}

export interface FixedEvent {
  event_id: string;
  type: string;
  occurred_at: string;
  schema_version: number;
  payload: Record<string, unknown>;
}

/** N events with fixed content: producing them again is a true duplicate. */
export const fixedEvents = (n: number, occurredAt = new Date(Date.now() - 3_600_000).toISOString()): FixedEvent[] =>
  Array.from({ length: n }, (_, i) => ({ event_id: randomUUID(), type: i % 2 ? 'page.view' : 'click', occurred_at: occurredAt, schema_version: 1, payload: { value: i % 10, i } }));

const RECEIVED_AT = new Date('2026-11-28T09:00:00.000Z');

/** Produce exactly these events (JSON, like the API's Stage 2 encoding), keyed by event_id. */
export async function produceFixed(topic: string, tenant: string, events: FixedEvent[], chunk = 500): Promise<void> {
  const producer = createKafka({ ...loadKafkaClientConfig(process.env, 'ch-sink-e2e'), logLevel: 'error' }).producer({ kafkaJS: { acks: -1, idempotent: true }, 'linger.ms': 0 } as any);
  await producer.connect();
  try {
    for (let i = 0; i < events.length; i += chunk) {
      const messages = events.slice(i, i + chunk).map((event) => {
        const e = encodeEvent({ tenantId: tenant, event, receivedAt: RECEIVED_AT, requestId: 'ch-e2e', keyMode: 'event' });
        return { key: e.key, value: e.value, headers: e.headers };
      });
      await producer.send({ topic, messages });
    }
  } finally {
    await producer.disconnect();
  }
}

/** Raw records (poison), keyed so they land on a given key's partition. */
export async function produceRaw(topic: string, records: { key: string; value: string }[]): Promise<void> {
  const producer = createKafka({ ...loadKafkaClientConfig(process.env, 'ch-sink-e2e-raw'), logLevel: 'error' }).producer({ kafkaJS: { acks: -1, idempotent: true }, 'linger.ms': 0 } as any);
  await producer.connect();
  try {
    await producer.send({ topic, messages: records.map((r) => ({ key: r.key, value: Buffer.from(r.value), headers: { received_at: new Date().toISOString() } })) });
  } finally {
    await producer.disconnect();
  }
}

const TOXI = process.env.TOXI_URL ?? 'http://localhost:8474';
export async function setChProxy(enabled: boolean) {
  const r = await fetch(`${TOXI}/proxies/ch`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ enabled }) });
  if (!r.ok) throw new Error(`toxiproxy: ${r.status} ${await r.text()} (run make toxiproxy)`);
}

/** Path B (S4-F6): one aggregate record per (key, version), the processor's field names. */
export function aggRecord(tenant: string, o: { type?: string; window?: '1m' | '1h' | '5m_s1m'; start: number; partition?: number; cnt: number; isFinal?: boolean; sum?: number }): AggregateRecordV1 {
  const size = o.window === '1h' ? 3_600_000 : o.window === '5m_s1m' ? 300_000 : 60_000;
  const isFinal = o.isFinal ?? false;
  return {
    tenant_id: tenant, type: o.type ?? 'click', window: o.window ?? '1m', window_start: o.start, window_end: o.start + size, src_partition: o.partition ?? 0,
    cnt: o.cnt, value_cnt: o.cnt, sum_value: o.sum ?? o.cnt, min_value: 1, max_value: o.cnt, max_received_at: o.start + 1_000, contributions: o.cnt,
    version: 2 * o.cnt + (isFinal ? 1 : 0), is_final: isFinal, kind: isFinal ? 'final' : 'early', watermark_ms: null, emitted_at: Date.now(), processor_id: 'e2e',
  };
}

const aggKey = (r: AggregateRecordV1) => `${r.tenant_id}|${r.type}|${r.window}|${r.window_start}|${r.src_partition}`;

/** Produce aggregate records as the processor does (Avro aggregates.out-value, key = the window key), in this order. */
export async function produceAggregates(topic: string, records: AggregateRecordV1[], chunk = 500): Promise<void> {
  const serde = new RecordSerde<AggregateRecordV1>(new RegistryClient({ url: process.env.SCHEMA_REGISTRY_URL || 'http://localhost:8081', timeoutMs: 3_000 }), { subject: SUBJECT_AGGREGATES_OUT, schema: latestSchema(SUBJECT_AGGREGATES_OUT).parsed });
  await serde.init();
  const producer = createKafka({ ...loadKafkaClientConfig(process.env, 'ch-sink-e2e-agg'), logLevel: 'error' }).producer({ kafkaJS: { acks: -1, idempotent: true }, 'linger.ms': 0 } as any);
  await producer.connect();
  try {
    for (let i = 0; i < records.length; i += chunk) {
      await producer.send({ topic, messages: records.slice(i, i + chunk).map((r) => ({ key: aggKey(r), value: serde.encode(r), headers: { version: String(r.version), kind: r.kind } })) as any });
    }
  } finally {
    await producer.disconnect();
  }
}

export interface AggWindowRow {
  type: string;
  window_start: string;
  src_partition: number;
  cnt: number;
  version: number;
  is_final: number;
}

/** Read-side probe of the Path B tables of the TEST database. */
export class AggProbe {
  readonly ch = new Ch(loadChConfig(process.env, 'sink-clickhouse-e2e-agg'));

  /** Rows as stored: several versions of a key until a merge. */
  async count(tenant: string, table = 'agg_1m'): Promise<number> {
    const r = await this.ch.query<{ n: string }>('SELECT count() AS n FROM {table:Identifier} WHERE tenant_id = {tenant:String}', { table, tenant });
    return Number(r[0].n);
  }

  /** One row per key, the highest version (FINAL), or (plain) the rows as stored. */
  async rows(tenant: string, table = 'agg_1m', final = true): Promise<AggWindowRow[]> {
    const sql = `SELECT type, window_start, src_partition, cnt, version, is_final FROM {table:Identifier} ${final ? 'FINAL' : ''} WHERE tenant_id = {tenant:String} ORDER BY type, window_start, src_partition, version`;
    return (await this.ch.query<any>(sql, { table, tenant })).map((r) => ({ ...r, src_partition: Number(r.src_partition), cnt: Number(r.cnt), version: Number(r.version), is_final: Number(r.is_final) }));
  }

  async optimize(table = 'agg_1m') {
    await this.ch.command(`OPTIMIZE TABLE ${assertIdentifier(table)} FINAL`);
  }

  close() {
    return this.ch.close();
  }
}

export { sleep };
