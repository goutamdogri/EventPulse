// The processor's consumer (S4-F2, S4-F3): group `processor` on events.raw, one LANE per partition (sequential inside
// a partition, partitions in parallel). Each lane owns a WindowEngine; one WatermarkTracker covers every owned
// partition.
//
// Per event:   observe its event time -> recompute the global watermark -> classify and merge it (on time / late
//              within the allowed lateness / late beyond it). An event some window rejected goes to the side output
//              (events.late), once, listing those windows.
// Per batch:   dead letters and side-output records are ACKED before eachBatch returns, i.e. before the batch's
//              offsets can advance (at least once); then every lane fires (watermark >= end) and evicts
//              (watermark >= end + lateness).
// Every tick:  (TIMER_TICK_MS) refresh "caught up" (position vs log end), recompute the watermark (idle partitions
//              leave the minimum), fire and evict: windows close even when no event arrives.
//
// v1 keeps state in memory only (step 7 adds checkpoints), so:
//   - on ASSIGN, a partition starts with an empty engine and is rebuilt from its EARLIEST retained offset, never from
//     the committed offset (resuming there would come back without the earlier records);
//   - on REVOKE, its engine and watermark clock are dropped;
//   - Kafka commits (auto) only feed the lag metric.
// The watermark covers the partitions THIS instance owns. With more members in the group it would ignore theirs: a
// warning and ep_processor_watermark_partial = 1 until step 7 shares watermarks through processor_checkpoint.

import { KafkaJS, RdKafkaErrors, createKafka } from '@eventpulse/kafka-config';
import type { Consumer } from '@eventpulse/kafka-config';
import { RegistryUnavailableError } from '@eventpulse/schema';
import type { EventSerde } from '@eventpulse/schema';
import type { DeadLetter, DlqRecorder, DlqSink, RawMessage } from '@eventpulse/sink-common';
import { WatermarkTracker, WindowEngine } from '@eventpulse/windowing';
import type { SnapshotFilter, SnapshotRow } from '@eventpulse/windowing';
import type { ProcessorConfig } from './config.js';
import { decodeRecord } from './decode.js';
import type { ProcessorMetrics } from './metrics.js';
import { buildLateRecord, latenessBucket } from './side-output.js';
import type { LatePublisher, LateRecord } from './side-output.js';

type TopicPartition = { topic: string; partition: number };
type Admin = ReturnType<ReturnType<typeof createKafka>['admin']>;

interface Lane {
  partition: number;
  engine: WindowEngine;
  /** Next offset to process (after the last one merged). */
  position?: string;
  batches: number;
  deadLetters: number;
  sideOutput: number;
  rebuiltAt: string;
}

export interface ProcessorDeps {
  serde: Pick<EventSerde, 'prefetch' | 'decode'>;
  dlq?: { sink: DlqSink; recorder: DlqRecorder };
  late: Pick<LatePublisher, 'publish'>;
  metrics: ProcessorMetrics;
  log: (s: string) => void;
  now?: () => number;
}

export class Processor {
  private readonly consumer: Consumer;
  private readonly lanes = new Map<number, Lane>();
  /** Replaced (reset to -Infinity) whenever every lane is gone: a rebuild from the earliest offset replays old event
   * time, which a watermark left at its old value would classify as late beyond the policy. */
  private tracker: WatermarkTracker;
  private readonly pauseTimers = new Set<NodeJS.Timeout>();
  private readonly now: () => number;
  private admin?: Admin;
  private tickTimer?: NodeJS.Timeout;
  private ticking = false;
  private topicPartitions?: number;
  private partialWarned = false;
  private running = false;
  private joined = false;

  constructor(
    private readonly cfg: ProcessorConfig,
    private readonly d: ProcessorDeps,
  ) {
    this.now = d.now ?? Date.now;
    this.tracker = new WatermarkTracker(cfg.watermark);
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

  get watermark() {
    return this.tracker.global;
  }

  async start() {
    this.admin = createKafka(this.cfg.kafka).admin();
    await this.admin.connect();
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
        const { letters, late } = this.process(lane, messages);
        // Acknowledged before eachBatch returns, i.e. before these offsets can be resolved and committed.
        await this.deadLetter(lane, letters);
        await this.sideOutput(lane, late);
        lane.batches++;
        const last = messages.at(-1);
        if (last) lane.position = String(BigInt(last.offset) + 1n);
        this.tracker.setCaughtUp(lane.partition, Number(batch.offsetLag()) === 0);
        this.advanceAll(this.tracker.compute(this.now()));
        this.d.metrics.batchDuration.observe((performance.now() - t0) / 1000);
        this.updateGauges();
      },
    });
    this.running = true;
    this.tickTimer = setInterval(() => void this.tick(), this.cfg.timerTickMs);
    this.log(
      `[processor] ${this.cfg.processorId}: joined group ${this.cfg.consumer.groupId} on ${this.topic}, windows ${this.cfg.windows.map((w) => w.name).join(',')}, out-of-orderness ${this.cfg.watermark.outOfOrdernessMs} ms, lateness ${this.cfg.allowedLatenessMs} ms, idle ${this.cfg.watermark.idleDetection ? `${this.cfg.watermark.idleTimeoutMs} ms` : 'off'}`,
    );
  }

  async stop() {
    if (!this.running) return;
    this.running = false;
    if (this.tickTimer) clearInterval(this.tickTimer);
    for (const t of this.pauseTimers) clearTimeout(t);
    await this.consumer.disconnect();
    await this.admin?.disconnect().catch(() => undefined);
    this.log('[processor] left the group');
  }

  /** Read-only snapshot of every owned partition's state (GET /debug/state): windows not evicted yet. */
  snapshot(f: SnapshotFilter = {}): SnapshotRow[] {
    return [...this.lanes.values()].sort((a, b) => a.partition - b.partition).flatMap((l) => l.engine.snapshot(f));
  }

  stats() {
    const partitions: Record<string, unknown> = {};
    for (const l of [...this.lanes.values()].sort((a, b) => a.partition - b.partition)) {
      partitions[l.partition] = {
        ...l.engine.stats(),
        fired: l.engine.firedByWindow,
        evicted: l.engine.evictedByWindow,
        position: l.position,
        batches: l.batches,
        deadLetters: l.deadLetters,
        sideOutput: l.sideOutput,
        rebuiltAt: l.rebuiltAt,
      };
    }
    const wm = this.tracker.snapshot();
    const iso = (ms: number) => (Number.isFinite(ms) ? new Date(ms).toISOString() : null);
    return {
      processorId: this.cfg.processorId,
      assigned: [...this.lanes.keys()].sort((a, b) => a - b),
      watermark: {
        global: Number.isFinite(wm.global) ? wm.global : null,
        globalIso: iso(wm.global),
        partitions: Object.fromEntries(wm.partitions.map((p) => [p.partition, { watermark: Number.isFinite(p.watermark) ? p.watermark : null, maxEventTs: iso(p.maxEventTs), idle: p.idle, caughtUp: p.caughtUp }])),
        partial: this.topicPartitions !== undefined && this.lanes.size < this.topicPartitions,
      },
      partitions,
    };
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

  /** One timer tick: caught-up refresh, watermark, fire / evict, gauges. Also callable from tests. */
  async tick(): Promise<void> {
    if (!this.running || this.ticking) return;
    this.ticking = true;
    try {
      await this.refreshCaughtUp();
      this.advanceAll(this.tracker.compute(this.now()));
      this.updateGauges();
    } catch (e) {
      this.log(`[processor] tick failed: ${(e as Error).message}`);
    } finally {
      this.ticking = false;
    }
  }

  // ---------------------------------------------------------------------------------------------------------------

  /** Decode, classify and merge one batch; returns the dead letters and the side-output records to publish. */
  private process(lane: Lane, messages: RawMessage[]): { letters: DeadLetter[]; late: LateRecord[] } {
    const opts = { serde: this.d.serde, acceptJson: this.cfg.schema.acceptJson };
    const letters: DeadLetter[] = [];
    const late: LateRecord[] = [];
    const m = this.d.metrics;
    let merged = 0;
    const before = { ...lane.engine.assignmentsByWindow };
    for (const msg of messages) {
      const r = decodeRecord(msg, opts, this.cfg.valuePath);
      if (!r.ok) {
        letters.push(r.letter);
        m.decodeErrors.labels(r.letter.errorCode).inc();
        continue;
      }
      const now = this.now();
      const wasIdle = this.tracker.observe(lane.partition, r.event.occurredAtMs, now);
      const wm = this.tracker.compute(now);
      const res = lane.engine.onEvent(r.event, wm);
      merged++;
      for (const w of res.stateLimitWindows) m.stateLimitRejections.labels(w).inc();
      if (res.lateAcceptedWindows.length > 0 || res.beyondWindows.length > 0) m.lateEvents.labels(latenessBucket(res.latenessMs), res.beyondWindows.length > 0 ? 'side_output' : 'accepted').inc();
      const rec = buildLateRecord({ event: r.event, row: r.row, watermark: wm, beyondWindows: res.beyondWindows, stateLimitWindows: res.stateLimitWindows, partitionWasIdle: wasIdle, processorId: this.cfg.processorId, srcTopic: this.topic, emittedAt: now });
      if (rec) late.push(rec);
    }
    if (merged > 0) m.events.labels(String(lane.partition)).inc(merged);
    for (const [w, n] of Object.entries(lane.engine.assignmentsByWindow)) if (n > (before[w] ?? 0)) m.assignments.labels(w).inc(n - (before[w] ?? 0));
    return { letters, late };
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

  private async sideOutput(lane: Lane, records: LateRecord[]) {
    if (records.length === 0) return;
    await this.d.late.publish(records);
    lane.sideOutput += records.length;
    for (const r of records) this.d.metrics.sideOutput.labels(r.reason).inc();
  }

  /** Fire and evict in every lane at this watermark. */
  private advanceAll(wm: number) {
    for (const lane of this.lanes.values()) {
      const r = lane.engine.advance(wm);
      for (const f of r.fired) this.d.metrics.fired.labels(f.window).inc();
      for (const e of r.evicted) this.d.metrics.evicted.labels(e.window).inc();
    }
  }

  /** caughtUp = this lane's position has reached the partition's log end (also for partitions that never had a batch). */
  private async refreshCaughtUp() {
    if (!this.admin || this.lanes.size === 0) return;
    const offsets = await this.admin.fetchTopicOffsets(this.topic);
    this.topicPartitions = offsets.length;
    for (const o of offsets) {
      const lane = this.lanes.get(o.partition);
      if (!lane) continue;
      const position = lane.position ?? o.low; // nothing read yet: we start at the beginning (low)
      this.tracker.setCaughtUp(o.partition, BigInt(position) >= BigInt(o.high));
    }
    const partial = this.lanes.size < offsets.length;
    this.d.metrics.watermarkPartial.set(partial ? 1 : 0);
    if (partial && !this.partialWarned) {
      this.partialWarned = true;
      console.warn(
        `[processor] WARNING: this instance owns ${this.lanes.size} of ${offsets.length} partitions of ${this.topic}: its watermark ignores the others' event time until watermarks are shared (step 7). Run ONE processor per group for now.`,
      );
    }
    if (!partial) this.partialWarned = false;
  }

  private updateGauges() {
    const m = this.d.metrics;
    const open: Record<string, number> = {};
    for (const lane of this.lanes.values()) {
      const st = lane.engine.stats();
      for (const w of this.cfg.windows) m.stateEntries.labels(String(lane.partition), w.name).set(st.byWindow[w.name] ?? 0);
      m.stateBytes.labels(String(lane.partition)).set(st.bytesEstimate);
      for (const [w, n] of Object.entries(st.openByWindow)) open[w] = (open[w] ?? 0) + n;
    }
    for (const w of this.cfg.windows) m.openWindows.labels(w.name).set(open[w.name] ?? 0);
    const snap = this.tracker.snapshot();
    if (Number.isFinite(snap.global)) {
      m.watermark.labels('global', '').set(snap.global);
      m.watermarkLag.set(Math.max(0, (this.now() - snap.global) / 1000));
    }
    for (const p of snap.partitions) {
      if (Number.isFinite(p.watermark)) m.watermark.labels('partition', String(p.partition)).set(p.watermark);
      m.partitionIdle.labels(String(p.partition)).set(p.idle ? 1 : 0);
    }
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
        this.lanes.set(p, {
          partition: p,
          engine: new WindowEngine(p, this.cfg.windows, { maxKeys: this.cfg.maxKeysPerPartition, allowedLatenessMs: this.cfg.allowedLatenessMs }),
          batches: 0,
          deadLetters: 0,
          sideOutput: 0,
          rebuiltAt: new Date().toISOString(),
        });
        this.tracker.add(p, this.now());
        // v1: rebuild from the earliest retained record (OFFSET_BEGINNING), whatever the committed offset says.
        this.consumer.seek({ topic: this.topic, partition: p, offset: '-2' });
        this.d.metrics.rebuilds.inc();
      }
      this.d.metrics.assignedPartitions.set(this.lanes.size);
      this.log(`[processor] assigned ${parts.join(', ') || '(none)'}: rebuilding from the earliest offset`);
    } else if (err.code === RdKafkaErrors.ERR__REVOKE_PARTITIONS) {
      for (const p of parts) {
        this.lanes.delete(p);
        this.tracker.remove(p);
        for (const w of this.cfg.windows) this.d.metrics.stateEntries.labels(String(p), w.name).set(0);
        this.d.metrics.stateBytes.labels(String(p)).set(0);
      }
      // The client rebalances eagerly (every partition revoked, then the new assignment). With no lane left, the next
      // assignment rebuilds everything from the earliest offset: event time starts over, so does the watermark.
      if (this.lanes.size === 0) this.tracker = new WatermarkTracker(this.cfg.watermark);
      this.d.metrics.assignedPartitions.set(this.lanes.size);
      this.log(`[processor] revoked ${parts.join(', ') || '(none)'}: state dropped`);
    }
  }

  private log(s: string) {
    this.d.log(s);
  }
}
