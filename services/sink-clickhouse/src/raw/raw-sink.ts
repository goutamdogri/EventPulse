// One sink role: a consumer group reading one topic and batch-inserting into one ClickHouse table.
//   raw  (S4-F1)  group sink-clickhouse       events.raw   -> events_raw
//   late (S4-F3)  group sink-clickhouse-late  events.late  -> late_events
//   agg  (S4-F6)  group sink-clickhouse-agg   aggregates.out -> agg_1m / agg_1h / agg_5m_s1m (routed per record)
// The role decides the decoder (the writer); everything below is shared.
//
// Per partition, one LANE: a PartitionBuffer plus a serial flush queue (a flush of a partition never overlaps
// another flush of the same partition; partitions flush in parallel).
//
//   fetch      eachBatch appends the records to the lane's buffer and RESOLVES their offsets locally (the client
//              would otherwise seek back to them). Nothing is committed to Kafka here.
//   flush      when the buffer is full (rows / bytes) inside eachBatch, or old (time) from the tick timer:
//              insert the head batch with its dedup token, THEN commit offset lastOffset + 1 to Kafka.
//              A crash before the commit -> the records are fetched again from the committed offset and the same
//              batch is re-inserted (dropped by the token, or collapsed by the merge: see buffer.ts).
//   failure    retryable / config / registry / blocked poison: the partition is PAUSED, and the SAME batch (kept in
//              lane.pending: same records, same token, even if more records were buffered meanwhile) is retried
//              after a backoff with jitter, forever. Lag grows; ingest is not affected; nothing is dead-lettered.
//   backpressure  a partition is also paused while its buffer holds more than CH_MAX_BUFFERED_ROWS.
//   rebalance  a revoked partition's lane is dropped with its buffer: what was not committed is re-read by the next
//              owner. A batch whose insert finishes after the revoke is not committed (the next owner's copy is
//              deduplicated).
//   shutdown   (SIGTERM) flush every lane, commit, leave the group.

import {
  KafkaJS,
  RdKafkaErrors,
  createKafka,
} from '@eventpulse/kafka-config';
import type { Consumer } from '@eventpulse/kafka-config';
import { chErrorName, classifyChError } from '@eventpulse/clickhouse';
import type { CrashPointName, FaultInjector } from '@eventpulse/fault-injector';
import { backoffMs } from '@eventpulse/retry';
import type { RawMessage } from '@eventpulse/sink-common';
import type { SinkConfig } from '../config.js';
import type { SinkMetrics } from '../metrics.js';
import { PartitionBuffer, dedupToken } from './buffer.js';
import type { Batch, FlushReason } from './buffer.js';
import { PoisonBlockedError } from './writer.js';
import type { WriteResult } from './writer.js';
import { traceBatch } from '@eventpulse/kafka-config';

/** Which role this consumer is: its topic, group and table. */
export interface SinkBinding {
  role: string;
  topic: string;
  groupId: string;
  table: string;
  /** The role's crash points (raw: raw-sink:*, agg: agg-sink:*; none: no point is hit). */
  points?: { afterFetch?: CrashPointName; afterInsertBeforeCommit?: CrashPointName; afterCommit?: CrashPointName };
}

export const RAW_POINTS: SinkBinding['points'] = { afterFetch: 'raw-sink:after-fetch', afterInsertBeforeCommit: 'raw-sink:after-insert-before-commit', afterCommit: 'raw-sink:after-commit' };
export const AGG_POINTS: SinkBinding['points'] = { afterInsertBeforeCommit: 'agg-sink:after-insert-before-commit', afterCommit: 'agg-sink:after-commit' };

/** What a role's writer does with one batch (raw/writer.ts BatchWriter). */
export interface Writer {
  write(messages: RawMessage[], token: string | undefined): Promise<WriteResult>;
}

type TopicPartition = { topic: string; partition: number };

interface Lane {
  partition: number;
  buf: PartitionBuffer<RawMessage>;
  chain: Promise<void>;
  busy: boolean;
  /** The batch that failed and is waiting for its retry: retried exactly as it was cut. */
  pending?: Batch<RawMessage>;
  attempt: number;
  failingSince?: number;
  retryTimer?: NodeJS.Timeout;
  paused: boolean;
  revoked: boolean;
  /** Highest offset buffered in this assignment: a redelivered record (<= it) is skipped, never buffered twice. */
  highest: bigint;
  committed?: string;
  lastToken?: string;
  lastError?: { at: string; message: string };
  batches: number;
  redeliveredSkipped: number;
}

export interface RawSinkStats {
  assigned: number[];
  partitions: Record<string, { buffered: number; bufferedBytes: number; oldestAgeMs: number; paused: boolean; retrying: boolean; attempt: number; committed?: string; lastToken?: string; batches: number; redeliveredSkipped: number; lastError?: { at: string; message: string } }>;
  /** Rows acknowledged by ClickHouse (blocks dropped by their dedup token included: see dedup). */
  rowsWritten: number;
  deadLetters: number;
  lastFlushAt?: string;
}

/** A sink role's consumer (the class kept its step 1 name). */
export class RawSink {
  private readonly consumer: Consumer;
  /** "<topic>@<Kafka topic id>": the dedup token prefix, unique to this incarnation of the topic (buffer.ts). */
  private topicRef?: string;
  private readonly lanes = new Map<number, Lane>();
  private tick?: NodeJS.Timeout;
  private running = false;
  private joined = false;
  private stopping = false;
  private rowsWritten = 0;
  private deadLetters = 0;
  private lastFlushAt?: string;
  /** Last time ClickHouse answered (insert or ping); undefined = never failed since start. */
  lastInsertFailureAt?: number;

  constructor(
    private readonly cfg: SinkConfig,
    readonly binding: SinkBinding,
    private readonly writer: Writer,
    private readonly metrics: SinkMetrics,
    private readonly faults: FaultInjector,
    private readonly logFn: (s: string) => void,
  ) {
    const c = cfg.consumer;
    this.consumer = createKafka({ ...cfg.kafka, clientId: `${cfg.kafka.clientId}-${binding.role}` }).consumer({
      kafkaJS: {
        groupId: binding.groupId,
        fromBeginning: c.fromBeginning,
        autoCommit: false,
        sessionTimeout: c.sessionTimeoutMs,
        heartbeatInterval: c.heartbeatIntervalMs,
        maxBytesPerPartition: c.maxBytesPerPartition,
        maxBytes: c.maxBytes,
        maxWaitTimeInMs: c.maxWaitMs,
        partitionAssigners: [KafkaJS.PartitionAssigners.roundRobin],
        allowAutoTopicCreation: false,
      },
      'js.consumer.max.batch.size': c.maxBatchSize,
      rebalance_cb: (err: { code: number }, assignment: TopicPartition[]) => this.onRebalance(err, assignment),
    } as any);
  }

  get topic() {
    return this.binding.topic;
  }

  get role() {
    return this.binding.role;
  }

  private log(s: string) {
    this.logFn(s.replace(/^\[raw\]/, `[${this.binding.role}]`));
  }

  /** Joined the group (an assignment arrived, possibly empty) and running. */
  get ready() {
    return this.running && this.joined;
  }

  /** Some partition's batch has kept failing for longer than CH_UNHEALTHY_AFTER_MS. */
  unhealthy(now = Date.now()): boolean {
    if (this.cfg.batch.unhealthyAfterMs === 0) return false;
    for (const l of this.lanes.values()) if (l.failingSince !== undefined && now - l.failingSince > this.cfg.batch.unhealthyAfterMs) return true;
    return false;
  }

  /** The topic's Kafka id (base64), which changes when the topic is deleted and recreated. */
  async fetchTopicRef(): Promise<string> {
    const admin = createKafka(this.cfg.kafka).admin();
    await admin.connect();
    try {
      const md = await admin.fetchTopicMetadata({ topics: [this.topic] });
      const id = (md[0] as { topicId?: { base64?: string } } | undefined)?.topicId?.base64;
      if (!id) throw new Error(`no topic id for ${this.topic} in the metadata`);
      return `${this.topic}@${id}`;
    } finally {
      await admin.disconnect();
    }
  }

  async start() {
    this.topicRef = await this.fetchTopicRef();
    this.log(`[raw] dedup token prefix ${this.topicRef}`);
    await this.consumer.connect();
    await this.consumer.subscribe({ topics: [this.topic] });
    await this.consumer.run({
      eachBatchAutoResolve: false,
      partitionsConsumedConcurrently: this.cfg.consumer.partitionsConcurrently,
      eachBatch: async (payload) => {
        const { batch } = payload;
        const lane = this.lane(batch.partition);
        let appended = 0;
        const now = Date.now();
        for (const m of batch.messages) {
          if (!payload.isRunning() || payload.isStale() || lane.revoked) break;
          const off = BigInt(m.offset);
          if (off <= lane.highest) {
            lane.redeliveredSkipped++;
            payload.resolveOffset(m.offset);
            continue;
          }
          lane.highest = off;
          lane.buf.push({
            offset: m.offset,
            bytes: m.value?.length ?? 0,
            at: now,
            item: { partition: batch.partition, offset: m.offset, timestamp: m.timestamp, key: m.key ?? null, value: m.value ?? null, headers: m.headers as Record<string, unknown> | undefined },
          });
          payload.resolveOffset(m.offset);
          appended++;
        }
        const pAfterFetch = this.binding.points?.afterFetch;
        if (appended > 0 && pAfterFetch) this.faults.hit(pAfterFetch, { rows: appended });
        this.metrics.bufferedRows.labels(this.role, String(lane.partition)).set(lane.buf.size);

        // Size-triggered flushes happen here, so a busy partition is only fetched as fast as it is stored.
        for (;;) {
          if (lane.revoked || lane.pending || this.stopping) break;
          const reason = lane.buf.due(Date.now());
          if (reason !== 'rows' && reason !== 'bytes') break;
          await this.enqueueFlush(lane, reason);
        }
        if (!lane.paused && lane.buf.size > this.cfg.batch.maxBufferedRows) this.pause(lane, 'buffer full');
      },
    });
    this.running = true;
    const tickMs = Math.max(20, Math.min(250, Math.floor(this.cfg.batch.flushIntervalMs / 4)));
    this.tick = setInterval(() => this.onTick(), tickMs);
    this.log(`[raw] joined group ${this.binding.groupId}, subscribed to ${this.topic} -> ${this.binding.table} (batch ${this.cfg.batch.maxRows} rows / ${this.cfg.batch.flushIntervalMs} ms)`);
  }

  async stop(timeoutMs = 15_000) {
    if (!this.running) return;
    this.stopping = true;
    if (this.tick) clearInterval(this.tick);
    const deadline = Date.now() + timeoutMs;
    for (const l of this.lanes.values()) if (l.retryTimer) clearTimeout(l.retryTimer);
    // Flush what is buffered (one attempt per batch: a failing ClickHouse is not waited for).
    await Promise.all(
      [...this.lanes.values()].map(async (l) => {
        while (!l.revoked && l.buf.size > 0 && Date.now() < deadline) {
          const before = l.buf.size;
          await this.enqueueFlush(l, 'shutdown');
          if (l.buf.size >= before) break; // failed: leave it uncommitted, the next start re-reads it
        }
      }),
    );
    this.running = false;
    await this.consumer.disconnect();
    this.log('[raw] left the group');
  }

  stats(now = Date.now()): RawSinkStats {
    const partitions: RawSinkStats['partitions'] = {};
    for (const l of [...this.lanes.values()].sort((a, b) => a.partition - b.partition)) {
      partitions[l.partition] = {
        buffered: l.buf.size,
        bufferedBytes: l.buf.bytes,
        oldestAgeMs: l.buf.oldestAgeMs(now),
        paused: l.paused,
        retrying: l.pending !== undefined,
        attempt: l.attempt,
        committed: l.committed,
        lastToken: l.lastToken,
        batches: l.batches,
        redeliveredSkipped: l.redeliveredSkipped,
        lastError: l.lastError,
      };
    }
    return { assigned: [...this.lanes.keys()].sort((a, b) => a - b), partitions, rowsWritten: this.rowsWritten, deadLetters: this.deadLetters, lastFlushAt: this.lastFlushAt };
  }

  /**
   * Group lag per partition: log end - committed. The committed offsets come from the group's own consumer, not from
   * admin.fetchOffsets: in librdkafka 2.16 an admin client's OffsetFetch error path (NOT_COORDINATOR, LEADER_NOT_AVAILABLE,
   * ...) calls rd_kafka_cgrp_op() on the admin client's NULL consumer-group handle and the process dies with SIGSEGV
   * (no log line). It killed this service and the processor while the realtime suites created and deleted topics.
   */
  async lag(): Promise<Map<number, number>> {
    const admin = createKafka(this.cfg.kafka).admin();
    await admin.connect();
    try {
      const ends = await admin.fetchTopicOffsets(this.topic);
      const committed = await this.consumer.committed(ends.map((e) => ({ topic: this.topic, partition: e.partition })), 5_000);
      const byPart = new Map<number, number>(committed.map((p) => [p.partition, Number(p.offset)]));
      const out = new Map<number, number>();
      for (const e of ends) {
        const c = byPart.get(e.partition) ?? -1;
        out.set(e.partition, Number(e.high) - (c < 0 ? Number(e.low) : c));
      }
      return out;
    } finally {
      await admin.disconnect();
    }
  }

  // ---------------------------------------------------------------------------------------------------------------

  private lane(partition: number): Lane {
    let l = this.lanes.get(partition);
    if (!l) {
      l = { partition, buf: new PartitionBuffer<RawMessage>(this.cfg.batch), chain: Promise.resolve(), busy: false, attempt: 0, paused: false, revoked: false, highest: -1n, batches: 0, redeliveredSkipped: 0 };
      this.lanes.set(partition, l);
    }
    return l;
  }

  private onTick() {
    const now = Date.now();
    for (const l of this.lanes.values()) {
      if (l.busy || l.revoked || l.pending || this.stopping) continue;
      const reason = l.buf.due(now);
      if (reason) void this.enqueueFlush(l, reason);
    }
  }

  /** Run one flush on the lane's serial queue (or join the one already queued). */
  private enqueueFlush(lane: Lane, reason: FlushReason): Promise<void> {
    if (lane.busy) return lane.chain;
    lane.busy = true;
    lane.chain = lane.chain
      .then(() => this.flushOnce(lane, reason))
      .catch((e) => this.log(`[raw] p${lane.partition}: flush bug: ${(e as Error).stack}`))
      .finally(() => {
        lane.busy = false;
      });
    return lane.chain;
  }

  private async flushOnce(lane: Lane, reason: FlushReason) {
    if (lane.revoked) return;
    const b = lane.pending ?? lane.buf.peek();
    if (!b) return;
    if (!this.topicRef) throw new Error('topic id unknown: start() fetches it before consuming');
    const token = this.cfg.batch.dedupToken ? dedupToken(this.topicRef, lane.partition, b) : undefined;
    lane.lastToken = token;
    this.faults.startBatch();
    try {
      // S7-F8 (step 2b): the flush is a span over the buffered rows' traces (parent: the last sampled row's `process`
      // span, links to the others); the ClickHouse insert inside it is its child (clickhouse.insert)
      const items = b.records.map((r) => r.item);
      const res = await traceBatch(`${this.binding.table} flush`, items.map((i) => i.headers), () => this.writer.write(items, token), { 'ep.sink.role': this.role, 'messaging.destination.partition.id': String(lane.partition) });
      if (lane.revoked) {
        this.log(`[raw] p${lane.partition}: batch ${b.firstOffset}-${b.lastOffset} stored after the partition was revoked: not committed (the next owner's copy is deduplicated)`);
        return;
      }
      const pts = this.binding.points ?? {};
      if (pts.afterInsertBeforeCommit) {
        this.faults.hit(pts.afterInsertBeforeCommit, { rows: res.rows });
        // Test seam: an error AFTER ClickHouse acked the insert (a lost response): the batch is retried with the same
        // token and must be dropped by ClickHouse, not stored twice.
        this.faults.maybeFail(pts.afterInsertBeforeCommit);
      }
      await this.commit(lane, b.nextOffset);
      if (pts.afterCommit) this.faults.hit(pts.afterCommit, { rows: res.rows });

      lane.buf.take(b);
      lane.pending = undefined;
      lane.batches++;
      this.lastInsertFailureAt = undefined;
      this.metrics.clickhouseUp.set(1);
      if (lane.attempt > 0) this.log(`[raw] p${lane.partition}: batch ${b.firstOffset}-${b.lastOffset} stored after ${lane.attempt} failed attempt(s)`);
      lane.attempt = 0;
      lane.failingSince = undefined;
      if (lane.paused && lane.buf.size <= this.cfg.batch.maxBufferedRows) this.resume(lane);

      this.rowsWritten += res.rows;
      this.lastFlushAt = new Date().toISOString();
      const m = this.metrics;
      m.flushed(this.role, reason);
      m.batches.labels(this.role, res.inserts > 1 ? 'bisected' : 'ok').inc();
      m.batchRows.labels(this.role).observe(b.records.length);
      m.batchBytes.labels(this.role).observe(b.bytes);
      m.insertDuration.labels(this.role).observe(res.insertMs / 1000);
      m.rowsInserted.labels(this.role).inc(res.rows);
      for (const [reasonCode, n] of res.deadLetters) {
        m.dlq.labels(this.role, reasonCode).inc(n);
        this.deadLetters += n;
      }
      const nowMs = Date.now();
      for (const r of res.receivedAt) m.ingestToStored.labels(this.role).observe(Math.max(0, (nowMs - Date.parse(r)) / 1000));
      m.bufferedRows.labels(this.role, String(lane.partition)).set(lane.buf.size);
    } catch (e) {
      this.failed(lane, b, e);
    }
  }

  private failed(lane: Lane, b: Batch<RawMessage>, e: unknown) {
    const err = e as Error;
    lane.pending = b;
    lane.attempt++;
    lane.failingSince ??= Date.now();
    lane.lastError = { at: new Date().toISOString(), message: err.message };
    const name = e instanceof PoisonBlockedError ? 'poison_blocked' : chErrorName(e) !== 'none' ? chErrorName(e) : err.name || 'error';
    this.metrics.retries.labels(this.role, name).inc();
    this.metrics.batches.labels(this.role, 'failed').inc();
    const isCh = !(e instanceof PoisonBlockedError) && err.name !== 'RegistryUnavailableError';
    if (isCh) {
      this.lastInsertFailureAt = Date.now();
      this.metrics.clickhouseUp.set(0);
    }
    const kind = isCh ? classifyChError(e) : 'blocked';
    const delay = backoffMs(lane.attempt, this.cfg.batch.retryBaseMs, this.cfg.batch.retryMaxMs);
    this.log(`[raw] p${lane.partition}: batch ${b.firstOffset}-${b.lastOffset} failed (${kind}, ${name}): ${err.message.slice(0, 300)}; attempt ${lane.attempt}, retry in ${delay} ms`);
    if (!lane.paused) this.pause(lane, `${kind} error`);
    if (this.stopping) return;
    lane.retryTimer = setTimeout(() => {
      lane.retryTimer = undefined;
      if (!lane.revoked && !this.stopping) void this.enqueueFlush(lane, 'retry');
    }, delay);
  }

  private async commit(lane: Lane, nextOffset: string) {
    try {
      await this.consumer.commitOffsets([{ topic: this.topic, partition: lane.partition, offset: nextOffset }]);
      lane.committed = nextOffset;
    } catch (e) {
      // The rows are stored. A lost commit only means they are fetched and inserted again (deduplicated).
      this.log(`[raw] p${lane.partition}: commit of offset ${nextOffset} failed (rows are stored; they will be re-read and deduplicated): ${(e as Error).message}`);
    }
  }

  private pause(lane: Lane, why: string) {
    try {
      this.consumer.pause([{ topic: this.topic, partitions: [lane.partition] }]);
      lane.paused = true;
      this.updatePausedGauge();
      this.log(`[raw] p${lane.partition}: paused (${why})`);
    } catch (e) {
      this.log(`[raw] p${lane.partition}: pause failed: ${(e as Error).message}`);
    }
  }

  private resume(lane: Lane) {
    try {
      this.consumer.resume([{ topic: this.topic, partitions: [lane.partition] }]);
      lane.paused = false;
      this.updatePausedGauge();
      this.log(`[raw] p${lane.partition}: resumed`);
    } catch (e) {
      this.log(`[raw] p${lane.partition}: resume failed: ${(e as Error).message}`);
    }
  }

  private updatePausedGauge() {
    this.metrics.pausedPartitions.labels(this.role).set([...this.lanes.values()].filter((l) => l.paused).length);
  }

  private onRebalance(err: { code: number }, assignment: TopicPartition[]) {
    const parts = assignment.filter((tp) => tp.topic === this.topic).map((tp) => tp.partition);
    if (err.code === RdKafkaErrors.ERR__ASSIGN_PARTITIONS) {
      this.joined = true;
      // A recreated topic gets a new id (and new offsets from 0): refresh the token prefix.
      void this.fetchTopicRef().then(
        (ref) => {
          if (ref !== this.topicRef) this.log(`[raw] topic id changed: dedup token prefix ${this.topicRef} -> ${ref}`);
          this.topicRef = ref;
        },
        (e) => this.log(`[raw] topic id refresh failed (keeping ${this.topicRef}): ${(e as Error).message}`),
      );
      this.metrics.rebalances.labels(this.role, 'assign').inc();
      for (const p of parts) {
        this.dropLane(p); // a fresh lane: start from the committed offset
        this.lane(p);
      }
      this.log(`[raw] assigned ${parts.join(', ') || '(none)'}`);
    } else if (err.code === RdKafkaErrors.ERR__REVOKE_PARTITIONS) {
      this.metrics.rebalances.labels(this.role, 'revoke').inc();
      for (const p of parts) this.dropLane(p);
      this.updatePausedGauge();
      this.log(`[raw] revoked ${parts.join(', ') || '(none)'}`);
    }
  }

  private dropLane(p: number) {
    const l = this.lanes.get(p);
    if (!l) return;
    l.revoked = true;
    if (l.retryTimer) clearTimeout(l.retryTimer);
    if (l.buf.size > 0) this.log(`[raw] p${p}: dropping ${l.buf.size} buffered record(s) (not committed: the next owner re-reads them)`);
    l.buf.clear();
    this.lanes.delete(p);
    this.metrics.bufferedRows.labels(this.role, String(p)).set(0);
  }
}
