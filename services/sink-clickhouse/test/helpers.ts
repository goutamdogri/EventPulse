// e2e helpers for sink-clickhouse: run the sink as a real child process (so it can be SIGKILLed), each test with its
// own throw-away topic, group and tenant. Topic/produce/offset helpers come from consumer-sink's e2e helpers (one
// implementation; they move with the Postgres sink's retirement in S4-F9).
import { spawn } from 'node:child_process';
import type { ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import { Ch, loadChConfig } from '@eventpulse/clickhouse';
import { createKafka, encodeEvent, loadKafkaClientConfig } from '@eventpulse/kafka-config';

export * from '../../consumer-sink/test/process-helpers.js';
import { sleep, waitFor } from '../../consumer-sink/test/process-helpers.js';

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
  const port = nextPort++;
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

export { sleep };
