// The processor's consumer (S4-F2, v1): group `processor` on events.raw, one LANE per partition (sequential inside
// a partition, partitions in parallel). Each lane owns a WindowEngine: every event is assigned to its windows and
// merged into the partition's keyed state.
//
// v1 keeps state in memory only, so:
//   - on ASSIGN, a partition starts with an empty engine and is rebuilt from its EARLIEST retained offset (a seek to
//     the beginning), never from the committed offset: resuming there would come back without the earlier records;
//   - on REVOKE, its engine is dropped (the next owner rebuilds it the same way);
//   - Kafka commits (auto, of the processed offsets) only feed the lag metric.
// Step 7 replaces the rebuild with checkpointed state + offsets in Postgres.
//
// Decoding failures are dead-lettered (events.dlq + dlq_meta, consumer group `processor`) and never block a
// partition. The registry being down DOES block (pause, then retry the batch): the data is fine, it just cannot be
// read yet.

import { KafkaJS, RdKafkaErrors, createKafka } from '@eventpulse/kafka-config';
import type { Consumer } from '@eventpulse/kafka-config';
import { RegistryUnavailableError } from '@eventpulse/schema';
import type { EventSerde } from '@eventpulse/schema';
import type { DeadLetter, DlqRecorder, DlqSink, RawMessage } from '@eventpulse/sink-common';
import { WindowEngine } from '@eventpulse/windowing';
import type { SnapshotFilter, SnapshotRow } from '@eventpulse/windowing';
import type { ProcessorConfig } from './config.js';
import { decodeRecord } from './decode.js';
import type { ProcessorMetrics } from './metrics.js';

type TopicPartition = { topic: string; partition: number };

interface Lane {
  partition: number;
  engine: WindowEngine;
  /** Next offset to process (after the last one merged). */
  position?: string;
  batches: number;
  deadLetters: number;
  rebuiltAt: string;
}

export interface ProcessorDeps {
  serde: Pick<EventSerde, 'prefetch' | 'decode'>;
  dlq?: { sink: DlqSink; recorder: DlqRecorder };
  metrics: ProcessorMetrics;
  log: (s: string) => void;
}

export class Processor {
  private readonly consumer: Consumer;
  private readonly lanes = new Map<number, Lane>();
  private readonly pauseTimers = new Set<NodeJS.Timeout>();
  private running = false;
  private joined = false;

  constructor(
    private readonly cfg: ProcessorConfig,
    private readonly d: ProcessorDeps,
  ) {
    const c = cfg.consumer;
    this.consumer = createKafka(cfg.kafka).consumer({
      kafkaJS: {
        groupId: c.groupId,
        fromBeginning: true,
        autoCommit: true,
        autoCommitInterval: 5_000,
        sessionTimeout: c.sessionTimeoutMs,
        heartbeatInterval: c.heartbeatIntervalMs,
        maxBytesPerPartition: c.maxBytesPerPartition,
        maxWaitTimeInMs: c.maxWaitMs,
        partitionAssigners: [KafkaJS.PartitionAssigners.roundRobin],
        allowAutoTopicCreation: false,
      },
      'js.consumer.max.batch.size': c.maxBatchSize,
      rebalance_cb: (err: { code: number }, assignment: TopicPartition[]) => this.onRebalance(err, assignment),
    } as any);
  }

  get topic() {
    return this.cfg.consumer.topic;
  }

  get ready() {
    return this.running && this.joined;
  }

  async start() {
    await this.consumer.connect();
    await this.consumer.subscribe({ topics: [this.topic] });
    await this.consumer.run({
      partitionsConsumedConcurrently: this.cfg.consumer.partitionsConcurrently,
      eachBatch: async (payload) => {
        const { batch } = payload;
        const lane = this.lanes.get(batch.partition);
        if (!lane) throw new Error(`no lane for partition ${batch.partition} (not assigned)`); // seek back; the rebalance creates it
        const t0 = performance.now();
        const messages: RawMessage[] = batch.messages.map((m) => ({ partition: batch.partition, offset: m.offset, key: m.key ?? null, value: m.value ?? null, headers: m.headers as Record<string, unknown> | undefined }));
        try {
          await this.d.serde.prefetch(messages.map((m) => m.value));
        } catch (e) {
          if (e instanceof RegistryUnavailableError) {
            this.pause(batch.partition, this.cfg.registryRetryMs, `schema registry unavailable: ${e.message}`);
            throw e; // the client seeks back to the first unprocessed record
          }
          throw e;
        }
        const letters = this.process(lane, messages);
        await this.deadLetter(lane, letters);
        lane.batches++;
        const last = messages.at(-1);
        if (last) lane.position = String(BigInt(last.offset) + 1n);
        this.d.metrics.batchDuration.observe((performance.now() - t0) / 1000);
        this.updateGauges(lane);
      },
    });
    this.running = true;
    this.log(`[processor] ${this.cfg.processorId}: joined group ${this.cfg.consumer.groupId} on ${this.topic}, windows ${this.cfg.windows.map((w) => w.name).join(',')}`);
  }

  async stop() {
    if (!this.running) return;
    this.running = false;
    for (const t of this.pauseTimers) clearTimeout(t);
    await this.consumer.disconnect();
    this.log('[processor] left the group');
  }

  /** Read-only snapshot of every owned partition's state (GET /debug/state). */
  snapshot(f: SnapshotFilter = {}): SnapshotRow[] {
    return [...this.lanes.values()].sort((a, b) => a.partition - b.partition).flatMap((l) => l.engine.snapshot(f));
  }

  stats() {
    const partitions: Record<string, unknown> = {};
    for (const l of [...this.lanes.values()].sort((a, b) => a.partition - b.partition)) {
      partitions[l.partition] = { ...l.engine.stats(), position: l.position, batches: l.batches, deadLetters: l.deadLetters, rebuiltAt: l.rebuiltAt };
    }
    return { processorId: this.cfg.processorId, assigned: [...this.lanes.keys()].sort((a, b) => a - b), partitions };
  }

  async lag(): Promise<Map<number, number>> {
    const admin = createKafka(this.cfg.kafka).admin();
    await admin.connect();
    try {
      const ends = await admin.fetchTopicOffsets(this.topic);
      const committed = await admin.fetchOffsets({ groupId: this.cfg.consumer.groupId, topics: [this.topic] });
      const byPart = new Map<number, number>((committed[0]?.partitions ?? []).map((p: any) => [p.partition, Number(p.offset)]));
      return new Map(ends.map((e) => [e.partition, Number(e.high) - Math.max(Number(e.low), byPart.get(e.partition) ?? -1)]));
    } finally {
      await admin.disconnect();
    }
  }

  // ---------------------------------------------------------------------------------------------------------------

  /** Decode and merge one batch; returns the undecodable records (to dead-letter before the offsets advance). */
  private process(lane: Lane, messages: RawMessage[]): DeadLetter[] {
    const opts = { serde: this.d.serde, acceptJson: this.cfg.schema.acceptJson };
    const letters: DeadLetter[] = [];
    let merged = 0;
    const before = { ...lane.engine.assignmentsByWindow };
    for (const m of messages) {
      const r = decodeRecord(m, opts, this.cfg.valuePath);
      if (!r.ok) {
        letters.push(r.letter);
        this.d.metrics.decodeErrors.labels(r.letter.errorCode).inc();
        continue;
      }
      const res = lane.engine.onEvent(r.event);
      merged++;
      for (const w of res.rejectedWindows) this.d.metrics.stateLimitRejections.labels(w).inc();
    }
    if (merged > 0) this.d.metrics.events.labels(String(lane.partition)).inc(merged);
    for (const [w, n] of Object.entries(lane.engine.assignmentsByWindow)) if (n > (before[w] ?? 0)) this.d.metrics.assignments.labels(w).inc(n - (before[w] ?? 0));
    return letters;
  }

  private async deadLetter(lane: Lane, letters: DeadLetter[]) {
    if (letters.length === 0) return;
    if (!this.d.dlq) {
      this.log(`[processor] p${lane.partition}: ${letters.length} undecodable record(s) skipped (SINK_DLQ_ENABLED=false), first at offset ${letters[0].raw.offset}: ${letters[0].errorMessage}`);
      return;
    }
    const published = await this.d.dlq.sink.publish(letters);
    await this.d.dlq.recorder.record(published);
    lane.deadLetters += letters.length;
    for (const l of letters) this.d.metrics.dlq.labels(l.errorCode).inc();
  }

  private updateGauges(lane: Lane) {
    const st = lane.engine.stats();
    for (const w of this.cfg.windows) this.d.metrics.stateEntries.labels(String(lane.partition), w.name).set(st.byWindow[w.name] ?? 0);
    this.d.metrics.stateBytes.labels(String(lane.partition)).set(st.bytesEstimate);
  }

  private pause(partition: number, ms: number, why: string) {
    try {
      this.consumer.pause([{ topic: this.topic, partitions: [partition] }]);
    } catch {
      return;
    }
    this.log(`[processor] p${partition}: paused ${ms} ms (${why})`);
    const t = setTimeout(() => {
      this.pauseTimers.delete(t);
      if (!this.running) return;
      try {
        this.consumer.resume([{ topic: this.topic, partitions: [partition] }]);
      } catch {
        /* revoked meanwhile */
      }
    }, ms);
    this.pauseTimers.add(t);
  }

  private onRebalance(err: { code: number }, assignment: TopicPartition[]) {
    const parts = assignment.filter((tp) => tp.topic === this.topic).map((tp) => tp.partition);
    if (err.code === RdKafkaErrors.ERR__ASSIGN_PARTITIONS) {
      this.joined = true;
      for (const p of parts) {
        this.lanes.set(p, { partition: p, engine: new WindowEngine(p, this.cfg.windows, this.cfg.maxKeysPerPartition), batches: 0, deadLetters: 0, rebuiltAt: new Date().toISOString() });
        // v1: rebuild from the earliest retained record (OFFSET_BEGINNING), whatever the committed offset says.
        this.consumer.seek({ topic: this.topic, partition: p, offset: '-2' });
        this.d.metrics.rebuilds.inc();
      }
      this.d.metrics.assignedPartitions.set(this.lanes.size);
      this.log(`[processor] assigned ${parts.join(', ') || '(none)'}: rebuilding from the earliest offset`);
    } else if (err.code === RdKafkaErrors.ERR__REVOKE_PARTITIONS) {
      for (const p of parts) {
        this.lanes.delete(p);
        for (const w of this.cfg.windows) this.d.metrics.stateEntries.labels(String(p), w.name).set(0);
        this.d.metrics.stateBytes.labels(String(p)).set(0);
      }
      this.d.metrics.assignedPartitions.set(this.lanes.size);
      this.log(`[processor] revoked ${parts.join(', ') || '(none)'}: state dropped`);
    }
  }

  private log(s: string) {
    this.d.log(s);
  }
}
