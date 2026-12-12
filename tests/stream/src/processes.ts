// Child processes for the stream e2e suite: the processor (this file) and sink-clickhouse (its own test helpers), each
// against throw-away topics and groups. Built first by pretest:e2e.
import { spawn } from 'node:child_process';
import type { ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import { createKafka, encodeEvent, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import type { KeyMode } from '@eventpulse/kafka-config';
import { RecordSerde, RegistryClient, SUBJECT_AGGREGATES_OUT, latestSchema } from '@eventpulse/schema';
import type { SnapshotRow } from '@eventpulse/windowing';
import { waitFor } from '../../../services/sink-clickhouse/test/helpers.js';
import type { GoldenEvent } from './golden.js';

export * from '../../../services/sink-clickhouse/test/helpers.js';

let nextPort = 19400 + Math.floor(Math.random() * 400);

export interface ProcessorProcess {
  proc: ChildProcess;
  port: number;
  log: string[];
  exited: Promise<{ code: number | null; signal: NodeJS.Signals | null }>;
  stats(): Promise<any>;
  state(q?: { tenant?: string; type?: string; window?: string }): Promise<SnapshotRow[]>;
  metrics(): Promise<string>;
  stop(): Promise<{ code: number | null; signal: NodeJS.Signals | null }>;
}

export function spawnProcessor(env: Record<string, string>): ProcessorProcess {
  // Never the REAL side output topic: every test passes its own throw-away LATE_TOPIC.
  if (!env.LATE_TOPIC || env.LATE_TOPIC === 'events.late') throw new Error('spawnProcessor: pass a throw-away LATE_TOPIC');
  if (!env.AGG_TOPIC || env.AGG_TOPIC === 'aggregates.out') throw new Error('spawnProcessor: pass a throw-away AGG_TOPIC');
  const port = nextPort++;
  const log: string[] = [];
  const proc = spawn(process.execPath, ['dist/main.js'], {
    cwd: resolve(import.meta.dirname, '../../../services/processor'),
    // PROCESSOR_ID (the checkpoint namespace) follows the group unless a test sets it: a restart with the same group
    // restores the same checkpoints; two tests never share them.
    env: {
      ...process.env,
      LOG_ENABLED: 'true',
      KAFKA_LOG_LEVEL: 'error',
      DEBUG_STATE: 'true',
      DEBUG_FLUSH: 'true',
      LAG_POLL_MS: '0',
      TIMER_TICK_MS: '200',
      CHECKPOINT_INTERVAL_MS: '500',
      WATERMARK_SHARE_INTERVAL_MS: '500',
      // the stream tests check the emitted aggregates record by record: no watermark punctuation unless a test asks
      AGG_PUNCTUATION_MS: '0',
      // the Stage 4 dedup contract (every id kept for the largest window + lateness): golden, recovery and late tests
      // expect a 1h window to take any event within its hour. The step 6b bounds (10 min, 30 000 ids a partition, which
      // refuse such an event once it is past them) are covered by the windowing unit tests (dedup.spec.ts).
      PROCESSOR_DEDUP_HORIZON_MS: String(10 * 365 * 86_400_000),
      PROCESSOR_DEDUP_MAX_IDS: '100000000',
      METRICS_PORT: String(port),
      PROCESSOR_ID: `t-${(env.CONSUMER_GROUP_ID ?? randomUUID()).slice(-56)}`,
      ...env,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  proc.stdout!.on('data', (d) => log.push(String(d)));
  proc.stderr!.on('data', (d) => log.push(String(d)));
  const exited = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((r) => proc.once('exit', (code, signal) => r({ code, signal })));
  const base = `http://localhost:${port}`;
  return {
    proc,
    port,
    log,
    exited,
    stats: async () => (await fetch(`${base}/debug/stats`)).json(),
    state: async (q = {}) => {
      const u = new URL(`${base}/debug/state`);
      for (const [k, v] of Object.entries(q)) if (v !== undefined) u.searchParams.set(k, v);
      return ((await (await fetch(u)).json()) as { rows: SnapshotRow[] }).rows;
    },
    metrics: async () => (await fetch(`${base}/metrics`)).text(),
    stop: async () => {
      if (proc.exitCode === null && proc.signalCode === null) proc.kill('SIGTERM');
      return exited;
    },
  };
}

export async function waitProcessorReady(p: ProcessorProcess, timeoutMs = 60_000) {
  await waitFor(async () => {
    try {
      return (await fetch(`http://localhost:${p.port}/readyz`)).ok;
    } catch {
      return false;
    }
  }, timeoutMs, `processor on :${p.port} to join its group\n${p.log.join('').slice(-3000)}`);
}

/** Events merged into state over every owned partition. */
export async function processedEvents(p: ProcessorProcess): Promise<number> {
  try {
    const st = await p.stats();
    return Object.values(st.partitions as Record<string, { events: number }>).reduce((s, x) => s + x.events, 0);
  } catch {
    return -1;
  }
}

/**
 * Produce the golden events exactly as the API would encode them (Stage 2 JSON value + received_at header).
 * S6-F7 (step 7b): `salt` = tenant -> K buckets, keyed tenant:bucket like a hot tenant at ingest-api (keyMode tenant).
 */
export async function produceGolden(topic: string, events: GoldenEvent[], keyMode: KeyMode = 'event', salt: Record<string, number> = {}): Promise<void> {
  const producer = createKafka({ ...loadKafkaClientConfig(process.env, 'stream-golden'), logLevel: 'error' }).producer({ kafkaJS: { acks: -1, idempotent: true }, 'linger.ms': 5 } as any);
  await producer.connect();
  try {
    for (let i = 0; i < events.length; i += 500) {
      const messages = events.slice(i, i + 500).map((e) => {
        const enc = encodeEvent({
          tenantId: e.tenant_id,
          event: { event_id: e.event_id, type: e.type, occurred_at: e.occurred_at, schema_version: 1, payload: e.payload },
          receivedAt: new Date(e.received_at),
          requestId: 'golden',
          keyMode,
          saltBuckets: salt[e.tenant_id] ?? 0,
        });
        return { key: enc.key, value: enc.value, headers: enc.headers };
      });
      await producer.send({ topic, messages });
    }
  } finally {
    await producer.disconnect();
  }
}

/** Produce events to ONE partition (idle / skew tests). */
export async function produceToPartition(topic: string, partition: number, events: GoldenEvent[]): Promise<void> {
  const producer = createKafka({ ...loadKafkaClientConfig(process.env, 'stream-partition'), logLevel: 'error' }).producer({ kafkaJS: { acks: -1, idempotent: true }, 'linger.ms': 5 } as any);
  await producer.connect();
  try {
    for (let i = 0; i < events.length; i += 500) {
      const messages = events.slice(i, i + 500).map((e) => {
        const enc = encodeEvent({
          tenantId: e.tenant_id,
          event: { event_id: e.event_id, type: e.type, occurred_at: e.occurred_at, schema_version: 1, payload: e.payload },
          receivedAt: new Date(e.received_at),
          requestId: 'stream-partition',
          keyMode: 'tenant',
        });
        return { key: enc.key, value: enc.value, headers: enc.headers, partition };
      });
      await producer.send({ topic, messages });
    }
  } finally {
    await producer.disconnect();
  }
}

/** Every 'sec' seconds from 'fromIso' for 'n' events, value i % 10. */
export function timeline(tenant: string, fromIso: string, n: number, sec: number, type = 'click'): GoldenEvent[] {
  const t0 = Date.parse(fromIso);
  return Array.from({ length: n }, (_, i) => {
    const t = t0 + i * sec * 1000;
    return { event_id: randomUUID(), tenant_id: tenant, type, occurred_at: new Date(t).toISOString(), received_at: new Date(t + 500).toISOString(), payload: { value: i % 10 } };
  });
}

/**
 * A reader of the processor's aggregate records (Avro aggregates.out-value). init() looks the writer schema up in the
 * registry once; decode() is synchronous afterwards.
 */
export async function aggregateReader() {
  const serde = new RecordSerde<Record<string, any>>(new RegistryClient({ url: process.env.SCHEMA_REGISTRY_URL || 'http://localhost:8081', timeoutMs: 3_000 }), {
    subject: SUBJECT_AGGREGATES_OUT,
    schema: latestSchema(SUBJECT_AGGREGATES_OUT).parsed,
  });
  await serde.init();
  return (value: Buffer) => serde.decode(value);
}
