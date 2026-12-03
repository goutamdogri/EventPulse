// Shared harness for the correctness suite. Topics, producing and offsets come from sink-clickhouse's e2e helpers
// (one implementation); this file adds what the Stage 3 tests need on top: group offset resets, the sink as a child
// process, and the read side of storage.
//
// S4-F9: the sink is sink-clickhouse (role raw, events.raw -> ClickHouse events_raw) and storage is read from
// ClickHouse (src/storage.ts). Until S4-F9 both were consumer-sink and Postgres `events`.
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { randomUUID } from 'node:crypto';
import { Pool } from 'pg';
import { createKafka, encodeEvent, loadKafkaClientConfig } from '@eventpulse/kafka-config';
import { spawnChSink, waitChSinkReady, metricValue } from '../../../services/sink-clickhouse/test/helpers.js';
import type { ChSinkProcess } from '../../../services/sink-clickhouse/test/helpers.js';
import { ClickHouseStorageReader } from './storage.js';

export * from '../../../services/sink-clickhouse/test/process-helpers.js';
export { metricValue };
export type { StorageReader, StoredEvent, Fingerprint } from './storage.js';

export type SinkProcess = ChSinkProcess;

/**
 * sink-clickhouse, role raw, as a child process (dist/main.js: `pretest:e2e` builds it). Tests pass the consumer
 * settings (CONSUMER_TOPIC, CONSUMER_GROUP_ID, DLQ_TOPIC, CH_BATCH_MAX_ROWS, ...). Defaults for tests: 200 ms flush
 * interval, fast retries, dedup-token hits polled every 500 ms, no dead-letter path unless DLQ_TOPIC is given.
 */
export function spawnSink(env: Record<string, string>): SinkProcess {
  // Without a throw-away DLQ_TOPIC the dead-letter path is off (a poison record blocks its partition): the default
  // would be the REAL events.dlq, which tests must never touch.
  const dlq: Record<string, string> = env.DLQ_TOPIC ? {} : { SINK_DLQ_ENABLED: 'false' };
  return spawnChSink({ CH_FLUSH_INTERVAL_MS: '200', CH_RETRY_BASE_MS: '50', CH_RETRY_MAX_MS: '500', DEDUP_POLL_MS: '500', ...dlq, ...env });
}

export const waitReady = (p: SinkProcess, timeoutMs?: number) => waitChSinkReady(p, timeoutMs);

/**
 * The raw role's /debug/stats (rowsWritten, deadLetters, partitions, dedup { blocks, rows }, lag). The dedup-token
 * hits are read from system.query_log first (fresh=1); query_log itself is flushed every 2 s.
 */
export async function rawStats(p: SinkProcess): Promise<any> {
  return (await (await fetch(`http://localhost:${p.port}/debug/stats?fresh=1`)).json()).raw;
}

const run = promisify(execFile);
const KAFKA_CONTAINER = process.env.KAFKA_CONTAINER ?? 'ep-kafka1';
const INTERNAL_BOOTSTRAP = process.env.KAFKA_INTERNAL_BOOTSTRAP ?? 'kafka1:19092';

/**
 * Moves a consumer group's committed offsets (kafka-consumer-groups.sh inside the broker container). The group
 * must have no active member: stop the sink first. Retried because a member that just left can still be seen for
 * a moment. `to` = 'earliest', or one offset per partition.
 */
export async function resetGroupOffsets(group: string, topic: string, to: 'earliest' | Record<number, number>): Promise<void> {
  const base = ['exec', KAFKA_CONTAINER, '/opt/kafka/bin/kafka-consumer-groups.sh', '--bootstrap-server', INTERNAL_BOOTSTRAP, '--group', group, '--reset-offsets', '--execute'];
  const commands =
    to === 'earliest'
      ? [[...base, '--topic', topic, '--to-earliest']]
      : Object.entries(to).map(([p, o]) => [...base, '--topic', `${topic}:${p}`, '--to-offset', String(o)]);
  for (const args of commands) {
    let last: unknown;
    for (let attempt = 0; attempt < 20; attempt++) {
      try {
        const { stdout, stderr } = await run('docker', args);
        if (/Error|inactive/i.test(stderr) && !/NEW-OFFSET/.test(stdout)) throw new Error(stderr.trim());
        last = undefined;
        break;
      } catch (e) {
        last = e;
        await new Promise((r) => setTimeout(r, 1000));
      }
    }
    if (last) throw new Error(`reset offsets of ${group} failed: ${(last as Error).message}`);
  }
}

/**
 * The read side of storage (ClickHouse events_raw, FINAL) plus the Postgres test database for the metadata tables
 * (dlq_meta, outbox, tenant config): `pool`.
 */
export class StoreProbe extends ClickHouseStorageReader {
  readonly pool = new Pool({ connectionString: process.env.DATABASE_URL, max: 2 });
  constructor() {
    super();
    this.pool.on('error', () => undefined);
  }

  /** Rows of dlq_meta for a throw-away DLQ topic, oldest first. */
  async dlqMeta(dlqTopic: string): Promise<any[]> {
    return (await this.pool.query('select * from dlq_meta where dlq_topic = $1 order by id', [dlqTopic])).rows;
  }

  /** Deletes the tenants' rows (ClickHouse) and, for a throw-away DLQ topic, its dlq_meta rows (Postgres). */
  override async cleanup(tenant: string | readonly string[], opts: { dlqTopic?: string } = {}) {
    await super.cleanup(tenant).catch(() => undefined);
    if (opts.dlqTopic) await this.pool.query('delete from dlq_meta where dlq_topic = $1', [opts.dlqTopic]);
  }

  override async end() {
    await Promise.all([super.end(), this.pool.end()]);
  }
}

export interface FixedEvent {
  event_id: string;
  type: string;
  occurred_at: string;
  schema_version: number;
  payload: Record<string, unknown>;
}

/**
 * occurred_at of fixed events: one day before this test process started, fixed for the process. Fixed, so a resend
 * is a true duplicate; relative to now, so events sent through the API stay inside its clock-skew bounds (S3-F8).
 */
export const FIXED_OCCURRED_AT = new Date(Date.now() - 86_400_000).toISOString();

/** N events with FIXED content (so producing them again is a true duplicate, not a conflicting one). */
export const fixedEvents = (n: number, tag = 'fixed'): FixedEvent[] =>
  Array.from({ length: n }, (_, i) => ({ event_id: randomUUID(), type: `${tag}.event`, occurred_at: FIXED_OCCURRED_AT, schema_version: 1, payload: { i } }));

/** Produce exactly these events (encoded like the API does), keyed by event_id; returns when Kafka acknowledged all. */
export async function produceFixed(topic: string, tenant: string, events: FixedEvent[]): Promise<void> {
  const producer = createKafka({ ...loadKafkaClientConfig(process.env, 'correctness-fixed'), logLevel: 'error' }).producer({ kafkaJS: { acks: -1, idempotent: true }, 'linger.ms': 0 } as any);
  await producer.connect();
  try {
    for (let i = 0; i < events.length; i += 500) {
      const messages = events.slice(i, i + 500).map((event) => {
        const e = encodeEvent({ tenantId: tenant, event, receivedAt: new Date('2026-11-27T10:00:01.000Z'), requestId: 'fixed', keyMode: 'event' });
        return { key: e.key, value: e.value, headers: e.headers };
      });
      await producer.send({ topic, messages });
    }
  } finally {
    await producer.disconnect();
  }
}
