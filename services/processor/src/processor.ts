// The processor's consumer (S4-F2, S4-F3): group `processor` on events.raw, one LANE per partition (sequential inside
// a partition, partitions in parallel). Each lane owns a WindowEngine; one WatermarkTracker covers every owned
// partition.
//
// Per event:   observe its event time -> recompute the global watermark -> classify and merge it (on time / late
//              within the allowed lateness / late beyond it). An event some window rejected goes to the side output
//              (events.late), once, listing those windows.
// Per batch:   every lane fires (watermark >= end) and evicts (watermark >= end + lateness); fired windows' finals and
//              late updates are collected; the lane's OUTBOX (dead letters, side output, aggregate records) is flushed.
// Every tick:  (TIMER_TICK_MS) refresh "caught up" (position vs log end), recompute the watermark (idle partitions
//              leave the minimum), fire and evict, collect (early records only every EARLY_EMIT_INTERVAL_MS), flush.
//
// The outbox (S4-F4): once a batch is MERGED into state, eachBatch must never throw: the client would seek back and
// the same events would be merged twice. So everything a batch produces (dead letters, side-output records, aggregate
// records in the engine's pending map) waits in the lane's outbox and is published by flushLane(); a failure (Kafka
// down) is counted and retried on the next tick, and a partition whose outbox grows past MAX_PENDING_EMITS is paused
// until it drains (backpressure). Nothing in the outbox is lost while the process lives; v1 rebuilds it on restart by
// replaying from the earliest offset, step 7 checkpoints it.
//
// CHECKPOINTS (S4-F5, docs/design/processor.md "Checkpoint protocol"; CHECKPOINT_ENABLED=false = the v1 behavior):
//   - every CHECKPOINT_INTERVAL_MS (or CHECKPOINT_EVERY_EVENTS), on the tick, per lane: the engine snapshot (windows,
//     pending emissions, dedup index), the partition clock and the unsent outbox are serialized SYNCHRONOUSLY at a
//     batch boundary (process() is synchronous, so the state is exactly "every offset below position"), then written
//     with the offset and the partition watermark in ONE Postgres transaction, conditional on the previous
//     checkpoint_id (fencing: 0 rows = a newer owner wrote, the lane is dropped and paused);
//   - then the group offset is committed to Kafka, for the lag metric only;
//   - on ASSIGN (inside the rebalance callback, which the client awaits): load + claim the partition's checkpoint
//     (claim bumps checkpoint_id, so a zombie is the one fenced), restore the engine and the clock, and assign the
//     partition AT the checkpoint offset; no checkpoint = a fresh start at PROCESSOR_START;
//   - on REVOKE / shutdown: a final checkpoint (REVOKE_CHECKPOINT_TIMEOUT_MS), then the state is dropped;
//   - emission is independent of checkpoints: a record published after the last checkpoint is published again (same
//     key, same version) after a restore, and the agg sink replaces it. At least once, effectively once.
// WATERMARK SHARING: the partitions this instance does not own enter the global minimum with the watermark their
// owner last checkpointed (processor_checkpoint.watermark_ms / idle), read every WATERMARK_SHARE_INTERVAL_MS. A
// partition nobody checkpointed yet holds the minimum.
//
// Without checkpoints (v1): on ASSIGN a partition is rebuilt from PROCESSOR_START (earliest) whatever the committed
// offset says, Kafka commits (auto) only feed the lag metric, and a multi-member group gets a warning (no sharing).

import { hostname } from 'node:os';
import type { CrashPointName, FaultInjector } from '@eventpulse/fault-injector';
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
import type { AggregatePublisher } from './emit.js';
import { CHECKPOINT_FORMAT, CheckpointFormatError, decodeCheckpoint, encodeCheckpoint, windowsConfigHash } from './checkpoint/codec.js';
import type { CheckpointBody } from './checkpoint/codec.js';
import { CorruptCheckpointError } from './checkpoint/store.js';
import type { CheckpointStore } from './checkpoint/store.js';
import { logger } from './log.js';
import { isSampled, traceContextOf } from '@eventpulse/kafka-config';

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
  /** Produced by merged batches, not yet acknowledged (aggregate records wait in engine.pending). */
  outbox: { letters: DeadLetter[]; late: LateRecord[] };
  flushing: boolean;
  /**
   * S6-F7 (step 7b): the engine's fired-up-to watermark when this lane's pending records were last ALL acknowledged:
   * every record the lane built for a window ending at or before it is on aggregates.out. -Infinity until then.
   */
  publishedWm: number;
  /** Paused because the outbox is too big (MAX_PENDING_EMITS). */
  backpressured: boolean;
  flushErrors: number;
  lastFlushError?: { at: string; message: string };
  emitted: number;
  coalescedSeen: number;
  /** The engine's monotonic fired / evicted totals already added to the metrics. */
  firedSeen: Record<string, number>;
  evictedSeen: Record<string, number>;
  // --- checkpoints (S4-F5) ---
  /** The checkpoint_id this owner holds (null: none written yet). */
  checkpointId: number | null;
  lastCheckpointAt: number;
  /** What the last checkpoint covered: an unchanged lane is not written again. */
  checkpointSig?: string;
  checkpointing?: Promise<void>;
  checkpoints: number;
  lastCheckpointError?: { at: string; message: string };
  /** Another instance wrote a newer checkpoint: this lane stopped processing (paused, state dropped). */
  fenced: boolean;
  restoredFrom?: { checkpointId: number; offset: string; owner: string; at: string; outcome: string };
  /** Restore -> caught up to the log end seen at the restore (recovery time, replayed records). */
  recovery?: { startedAt: number; from: bigint; target: bigint; doneMs?: number };
}

export interface ProcessorDeps {
  serde: Pick<EventSerde, 'prefetch' | 'decode'>;
  dlq?: { sink: DlqSink; recorder: DlqRecorder };
  late: Pick<LatePublisher, 'publish'>;
  agg: Pick<AggregatePublisher, 'publish'> & Partial<Pick<AggregatePublisher, 'punctuate'>>;
  metrics: ProcessorMetrics;
  log: (s: string) => void;
  now?: () => number;
  /** Backfill mode: the watermark passed BACKFILL_EXIT_AFTER and everything was published. */
  onBackfillDone?: (summary: { emitted: number; filtered: number; watermark: number }) => void;
  /** S4-F5: the checkpoint store (absent = v1, CHECKPOINT_ENABLED=false). */
  store?: CheckpointStore;
  /** Crash points processor:* (tests). */
  faults?: FaultInjector;
  /** Unrecoverable (corrupt checkpoint, config change refused, store down at assignment): the process must exit. */
  onFatal?: (message: string) => void;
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
  private punctuationTimer?: NodeJS.Timeout;
  /** the last watermark sent as punctuation (AGG_PUNCTUATION_MS) */
  private punctuated = Number.NEGATIVE_INFINITY;
  private punctuating = false;
  private ticking = false;
  private topicPartitions?: number;
  private lastEarlyAt = 0;
  private partialWarned = false;
  private running = false;
  private joined = false;
  /** Partitions being restored inside the rebalance callback (not ready meanwhile). */
  private restoring = 0;
  private fatal?: string;
  private lastShareAt = 0;
  readonly owner = `${hostname()}:${process.pid}:${Date.now()}`;
  private readonly configHash: string;

  constructor(
    private readonly cfg: ProcessorConfig,
    private readonly d: ProcessorDeps,
  ) {
    this.now = d.now ?? Date.now;
    this.tracker = new WatermarkTracker(cfg.watermark);
    this.configHash = windowsConfigHash(cfg);
    const c = cfg.consumer;
    this.consumer = createKafka(cfg.kafka).consumer({
      kafkaJS: {
        groupId: c.groupId,
        fromBeginning: true,
        // With checkpoints the group offset is committed by hand after each checkpoint (lag monitoring only).
        autoCommit: !d.store,
        autoCommitInterval: 5_000,
        sessionTimeout: c.sessionTimeoutMs,
        heartbeatInterval: c.heartbeatIntervalMs,
        maxBytesPerPartition: c.maxBytesPerPartition,
        maxWaitTimeInMs: c.maxWaitMs,
        partitionAssigners: [KafkaJS.PartitionAssigners.roundRobin],
        allowAutoTopicCreation: false,
      },
      'js.consumer.max.batch.size': c.maxBatchSize,
      // Awaited by the client; an ASSIGN returns the assignment with explicit (restored) offsets.
      rebalance_cb: (err: { code: number }, assignment: TopicPartition[]) => this.onRebalance(err, assignment),
    } as any);
  }

  get topic() {
    return this.cfg.consumer.topic;
  }

  get ready() {
    return this.running && this.joined && this.restoring === 0 && !this.fatal;
  }

  get watermark() {
    return this.tracker.global;
  }

  /** PROCESSOR_START=timestamp: the offset of every partition at PROCESSOR_START_AT (seeked on assignment). */
  private startOffsets = new Map<number, string>();
  /** Backfill: records built outside the range and dropped, and whether onBackfillDone fired. */
  filtered = 0;
  private backfillDone = false;

  /** Backfill: windows whose start is in [BACKFILL_FROM, BACKFILL_TO) are published; no range = everything. */
  private inRange(ms: number) {
    const b = this.cfg.backfill;
    return !b || (ms >= b.fromMs && ms < b.toMs);
  }

  async start() {
    this.admin = createKafka(this.cfg.kafka).admin();
    await this.admin.connect();
    if (this.cfg.start === 'timestamp') {
      const at = this.cfg.startAtMs!;
      for (const o of await this.admin.fetchTopicOffsetsByTimestamp(this.topic, at)) this.startOffsets.set(o.partition, String(o.offset));
      this.log(`[processor] PROCESSOR_START=timestamp ${new Date(at).toISOString()}: offsets ${[...this.startOffsets].map(([p, o]) => `${p}:${o}`).join(' ')}`);
    }
    this.topicPartitions = (await this.admin.fetchTopicOffsets(this.topic)).length;
    if (this.cfg.backfill) {
      const b = this.cfg.backfill;
      this.log(`[processor] BACKFILL: publishing windows starting in [${new Date(b.fromMs).toISOString()}, ${new Date(b.toMs).toISOString()}), exit once the watermark reaches ${new Date(b.exitAfterMs).toISOString()}`);
    }
    await this.consumer.connect();
    await this.consumer.subscribe({ topics: [this.topic] });
    await this.consumer.run({
      // Offsets are resolved by hand, right after the merge: a pause during the batch (backpressure) marks it stale,
      // and the client does NOT auto-resolve a stale batch: it seeks back and delivers it again, which would merge
      // the same events twice (caught by the emission e2e test: 600 events, 1098 merged).
      eachBatchAutoResolve: false,
      partitionsConsumedConcurrently: this.cfg.consumer.partitionsConcurrently,
      eachBatch: async (payload) => {
        const { batch } = payload;
        const lane = this.lanes.get(batch.partition);
        if (!lane) throw new Error(`no lane for partition ${batch.partition} (not assigned)`); // seek back; the rebalance creates it
        if (lane.fenced) return; // a newer owner has it: never merge (paused; the next rebalance takes it away)
        const t0 = performance.now();
        const messages: RawMessage[] = batch.messages.map((m) => ({ partition: batch.partition, offset: m.offset, timestamp: m.timestamp, key: m.key ?? null, value: m.value ?? null, headers: m.headers as Record<string, unknown> | undefined }));
        try {
          await this.d.serde.prefetch(messages.map((m) => m.value));
        } catch (e) {
          if (e instanceof RegistryUnavailableError) {
            this.pause(batch.partition, this.cfg.registryRetryMs, `schema registry unavailable: ${e.message}`);
            throw e; // the client seeks back to the first unprocessed record
          }
          throw e;
        }
        // From here on the batch is MERGED: nothing may throw (see the header).
        const { letters, late } = this.process(lane, messages);
        this.crash('processor:after-update', messages.length);
        const last = messages.at(-1);
        if (last) payload.resolveOffset(last.offset); // merged: never deliver these again (see above)
        lane.outbox.letters.push(...letters);
        lane.outbox.late.push(...late);
        lane.batches++;
        if (last) lane.position = String(BigInt(last.offset) + 1n);
        this.checkRecovered(lane);
        this.tracker.setCaughtUp(lane.partition, Number(batch.offsetLag()) === 0);
        const wm = this.tracker.compute(this.now());
        this.advanceAll(wm);
        this.collectAll(wm, false);
        await this.flushLane(lane); // this partition's output before its next batch (errors are kept, not thrown)
        for (const other of this.lanes.values()) if (other !== lane && this.outboxSize(other) > 0) void this.flushLane(other);
        this.d.metrics.batchDuration.observe((performance.now() - t0) / 1000);
        this.updateGauges();
      },
    });
    this.running = true;
    this.tickTimer = setInterval(() => void this.tick(), this.cfg.timerTickMs);
    if (this.cfg.emit.punctuationMs > 0 && this.d.agg.punctuate) this.punctuationTimer = setInterval(() => void this.punctuate(), this.cfg.emit.punctuationMs);
    this.log(
      `[processor] ${this.cfg.processorId}: joined group ${this.cfg.consumer.groupId} on ${this.topic}, windows ${this.cfg.windows.map((w) => w.name).join(',')}, out-of-orderness ${this.cfg.watermark.outOfOrdernessMs} ms, lateness ${this.cfg.allowedLatenessMs} ms, idle ${this.cfg.watermark.idleDetection ? `${this.cfg.watermark.idleTimeoutMs} ms` : 'off'}`,
    );
  }

  async stop() {
    if (!this.running) return;
    this.running = false;
    if (this.tickTimer) clearInterval(this.tickTimer);
    if (this.punctuationTimer) clearInterval(this.punctuationTimer);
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
        emitted: l.emitted,
        built: l.engine.builtByKind,
        coalesced: l.engine.coalesced,
        dirty: l.engine.dirtyCount,
        outbox: { letters: l.outbox.letters.length, late: l.outbox.late.length, aggregates: l.engine.pending.size },
        backpressured: l.backpressured,
        flushErrors: l.flushErrors,
        lastFlushError: l.lastFlushError,
        rebuiltAt: l.rebuiltAt,
        checkpoint: {
          id: l.checkpointId,
          count: l.checkpoints,
          lastAt: l.lastCheckpointAt ? new Date(l.lastCheckpointAt).toISOString() : null,
          lastError: l.lastCheckpointError,
          fenced: l.fenced,
          restoredFrom: l.restoredFrom,
          recovery: l.recovery ? { from: String(l.recovery.from), target: String(l.recovery.target), doneMs: l.recovery.doneMs ?? null } : null,
        },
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
        remote: Object.fromEntries(wm.remote.map((r) => [r.partition, { watermark: Number.isFinite(r.watermark) ? r.watermark : null, idle: r.idle }])),
      },
      checkpoints: { enabled: !!this.d.store, owner: this.owner, configHash: this.configHash, restoring: this.restoring, fatal: this.fatal ?? null },
      partitions,
    };
  }

  async lag(): Promise<Map<number, number>> {
    const admin = createKafka(this.cfg.kafka).admin();
    await admin.connect();
    try {
      const ends = await admin.fetchTopicOffsets(this.topic);
      // The group's own consumer, not admin.fetchOffsets: an admin client's OffsetFetch error path in librdkafka 2.16
      // dereferences its NULL consumer-group handle (SIGSEGV, no log line; see RawSink.lag in sink-clickhouse).
      const committed = await this.consumer.committed(ends.map((e) => ({ topic: this.topic, partition: e.partition })), 5_000);
      const byPart = new Map<number, number>(committed.map((p) => [p.partition, Number(p.offset)]));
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
      if (this.now() - this.lastShareAt >= this.cfg.watermarkShareIntervalMs) await this.shareWatermarks();
      const now = this.now();
      const wm = this.tracker.compute(now);
      this.advanceAll(wm);
      const early = this.cfg.emit.early && now - this.lastEarlyAt >= this.cfg.emit.earlyIntervalMs;
      if (early) this.lastEarlyAt = now;
      this.collectAll(wm, early);
      // Checkpoint BEFORE the flush: the records just built are in it as pending (processor:after-checkpoint-before-emit).
      await Promise.all([...this.lanes.values()].filter((l) => this.checkpointDue(l, now)).map((l) => this.checkpointLane(l)));
      await Promise.all([...this.lanes.values()].map((l) => this.flushLane(l)));
      this.updateGauges();
      this.checkBackfillDone(wm);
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
    let dups = 0;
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
      const res = lane.engine.onEvent(r.event, wm, now);
      if (res.duplicate) {
        dups++;
        continue; // already merged: no contribution, no side output
      }
      merged++;
      this.rememberTrace(r.event.tenantId, r.event.type, msg.headers);
      for (const w of res.stateLimitWindows) m.stateLimitRejections.labels(w).inc();
      if (res.lateAcceptedWindows.length > 0 || res.beyondWindows.length > 0) m.lateEvents.labels(latenessBucket(res.latenessMs), res.beyondWindows.length > 0 ? 'side_output' : 'accepted').inc();
      const rec = buildLateRecord({ event: r.event, row: r.row, watermark: wm, beyondWindows: res.beyondWindows, stateLimitWindows: res.stateLimitWindows, partitionWasIdle: wasIdle, possibleDuplicate: res.beyondDedupHorizon, processorId: this.cfg.processorId, srcTopic: this.topic, emittedAt: now });
      if (rec && this.inRange(rec.occurred_at)) late.push(rec);
    }
    if (merged > 0) m.events.labels(String(lane.partition)).inc(merged);
    if (dups > 0) m.duplicates.labels(String(lane.partition)).inc(dups);
    for (const [w, n] of Object.entries(lane.engine.assignmentsByWindow)) if (n > (before[w] ?? 0)) m.assignments.labels(w).inc(n - (before[w] ?? 0));
    return { letters, late };
  }

  /**
   * S7-F8 (step 2b): the trace context of the last SAMPLED event per (tenant, type), at most 1000 keys. An aggregate has
   * many parents; it is published as a child of the last sampled event that contributed to its (tenant, type), so a
   * traced event's trace continues into aggregates.out (the consumer side links the rest). Emission often happens on
   * the timer, outside the batch that merged the event, hence the map.
   */
  private readonly traces = new Map<string, Record<string, unknown>>();

  private rememberTrace(tenantId: string, type: string, headers: Record<string, unknown> | undefined): void {
    if (!headers || !isSampled(traceContextOf(headers))) return;
    const key = `${tenantId}|${type}`;
    this.traces.delete(key);
    this.traces.set(key, { traceparent: headers.traceparent, ...(headers.tracestate ? { tracestate: headers.tracestate } : {}) });
    if (this.traces.size > 1000) this.traces.delete(this.traces.keys().next().value!);
  }

  private outboxSize(l: Lane): number {
    return l.outbox.letters.length + l.outbox.late.length + l.engine.pending.size;
  }

  /**
   * Publish the lane's outbox: dead letters, then side-output records, then aggregate records (in EMIT_BATCH_MAX
   * chunks, each acked before the next). Never throws: a failure is counted, kept, and retried by the next flush.
   */
  private async flushLane(lane: Lane): Promise<void> {
    if (lane.flushing || lane.fenced) return;
    lane.flushing = true;
    const m = this.d.metrics;
    try {
      if (lane.outbox.letters.length > 0) {
        const letters = lane.outbox.letters.slice();
        if (this.d.dlq) {
          const published = await this.d.dlq.sink.publish(letters);
          await this.d.dlq.recorder.record(published);
          for (const l of letters) m.dlq.labels(l.errorCode).inc();
        } else {
          this.log(`[processor] p${lane.partition}: ${letters.length} undecodable record(s) skipped (SINK_DLQ_ENABLED=false), first at offset ${letters[0].raw.offset}: ${letters[0].errorMessage}`);
        }
        lane.outbox.letters.splice(0, letters.length);
        lane.deadLetters += letters.length;
      }
      if (lane.outbox.late.length > 0) {
        const late = lane.outbox.late.slice();
        await this.d.late.publish(late);
        lane.outbox.late.splice(0, late.length);
        lane.sideOutput += late.length;
        for (const r of late) m.sideOutput.labels(r.reason).inc();
        this.crash('processor:after-side-output-before-checkpoint', late.length);
      }
      for (;;) {
        const batch = lane.engine.pending.list(this.cfg.emit.batchMax);
        if (batch.length === 0) {
          // nothing unsent: everything built up to the engine's fired-up-to watermark is on aggregates.out (step 7b)
          lane.publishedWm = Math.max(lane.publishedWm, lane.engine.firedUpToMs);
          break;
        }
        const now = this.now();
        const send = this.cfg.backfill ? batch.filter((r) => this.inRange(r.windowStart)) : batch;
        if (send.length > 0) await this.d.agg.publish(send, now, this.publishedWatermark(), (rec) => this.traces.get(`${rec.tenantId}|${rec.type}`));
        lane.engine.pending.ack(batch);
        if (send.length > 0) this.crash('processor:after-emit-before-checkpoint', send.length);
        this.filtered += batch.length - send.length;
        lane.emitted += send.length;
        if (send.length === 0) continue;
        m.emitBatchSize.observe(send.length);
        for (const r of send) {
          m.emits.labels(r.kind, r.window).inc();
          if (r.kind === 'late_update') m.reemits.labels(r.window).inc();
          if (r.dirtySince > 0) m.emitLatency.observe(Math.max(0, (now - r.dirtySince) / 1000));
        }
      }
    } catch (e) {
      lane.flushErrors++;
      lane.lastFlushError = { at: new Date().toISOString(), message: (e as Error).message };
      m.emitErrors.inc();
      this.log(`[processor] p${lane.partition}: output flush failed, kept for the next tick (${this.outboxSize(lane)} pending): ${(e as Error).message}`);
    } finally {
      lane.flushing = false;
      this.backpressure(lane);
    }
  }

  /**
   * S6-F7 (step 7b): the watermark stamped on aggregate records (watermark_ms): the minimum over this instance's
   * lanes of their published watermark, so a record stamped W is published AFTER every final, from any lane, of a
   * window ending at or before W. Stamping the global watermark at build time (Stage 4) was not enough: lanes publish
   * on their own schedule, so on one aggregates.out partition a lane could publish records stamped W before another
   * lane published an older window's partial, and a consumer that closes windows by the watermark it has seen (the
   * rule engine's EvalWatermark) closed it without that partial. A salted tenant's window has partials from up to K
   * lanes, which made this frequent. The lane's own value is its previous COMPLETED flush (never the send in
   * progress: a later message of the same send could carry a partial the stamp claims). Non-finite = null.
   * Several processor instances: this covers this instance's lanes only; RULE_EVAL_GRACE_MS covers the rest.
   */
  /**
   * Watermark punctuation (AGG_PUNCTUATION_MS): the published watermark, when it advanced, to every aggregates.out
   * partition. A failed send is retried at the next interval (nothing depends on one punctuation).
   */
  async punctuate(): Promise<void> {
    const wm = this.publishedWatermark();
    if (this.punctuating || !this.running || wm === null || wm <= this.punctuated || !this.d.agg.punctuate) return;
    this.punctuating = true;
    try {
      await this.d.agg.punctuate(wm, this.now());
      this.punctuated = wm;
      this.d.metrics.punctuations.inc();
    } catch (e) {
      this.log(`[processor] watermark punctuation failed (retried in ${this.cfg.emit.punctuationMs} ms): ${(e as Error).message}`);
    } finally {
      this.punctuating = false;
    }
  }

  private publishedWatermark(): number | null {
    let min = Number.POSITIVE_INFINITY;
    for (const l of this.lanes.values()) if (!l.fenced && l.publishedWm < min) min = l.publishedWm;
    return Number.isFinite(min) ? min : null;
  }

  /** Pause a partition whose outbox is over MAX_PENDING_EMITS; resume it once it is back under half of that. */
  private backpressure(lane: Lane) {
    const size = this.outboxSize(lane);
    const max = this.cfg.emit.maxPending;
    if (!lane.backpressured && size > max) {
      lane.backpressured = true;
      this.d.metrics.backpressured.inc();
      try {
        this.consumer.pause([{ topic: this.topic, partitions: [lane.partition] }]);
      } catch {
        /* revoked */
      }
      this.log(`[processor] p${lane.partition}: paused, ${size} records waiting to be published (MAX_PENDING_EMITS ${max})`);
    } else if (lane.backpressured && size <= max / 2) {
      lane.backpressured = false;
      try {
        this.consumer.resume([{ topic: this.topic, partitions: [lane.partition] }]);
      } catch {
        /* revoked */
      }
      this.log(`[processor] p${lane.partition}: resumed (${size} waiting)`);
    }
  }

  /** Build records: fired windows always, open windows when `early` (the EARLY_EMIT_INTERVAL_MS tick). */
  private collectAll(wm: number, early: boolean) {
    for (const lane of this.lanes.values()) {
      lane.engine.collect(wm, { early });
      const c = lane.engine.coalesced;
      if (c > lane.coalescedSeen) this.d.metrics.earlyCoalesced.inc(c - lane.coalescedSeen);
      lane.coalescedSeen = c;
    }
  }

  /** End of input (POST /debug/flush, tests and backfill): advance to `watermark` (+Infinity: everything), emit, publish. */
  async flushAll(watermark = Number.POSITIVE_INFINITY): Promise<{ fired: number; evicted: number; pending: number }> {
    let fired = 0;
    let evicted = 0;
    for (const lane of this.lanes.values()) {
      const r = lane.engine.advance(watermark, this.now());
      fired += r.fired.length;
      evicted += r.evicted.length;
      this.syncCounters(lane);
    }
    this.collectAll(watermark, true);
    // A flush already running on a lane (the tick's) makes flushLane return at once: wait until every outbox is empty
    // (or 30 s: Kafka down), so the caller knows everything was acknowledged.
    const deadline = this.now() + 30_000;
    for (;;) {
      await Promise.all([...this.lanes.values()].map((l) => this.flushLane(l)));
      const left = [...this.lanes.values()].reduce((s, l) => s + this.outboxSize(l), 0);
      if (left === 0 || this.now() > deadline) return { fired, evicted, pending: left };
      await new Promise((r) => setTimeout(r, 50));
    }
  }

  /** Backfill: done once the watermark reached BACKFILL_EXIT_AFTER and every outbox is empty. */
  checkBackfillDone(wm = this.tracker.global) {
    const b = this.cfg.backfill;
    if (!b || this.backfillDone || !(wm >= b.exitAfterMs) || this.lanes.size === 0) return;
    if ([...this.lanes.values()].some((l) => this.outboxSize(l) > 0)) return;
    this.backfillDone = true;
    const emitted = [...this.lanes.values()].reduce((s, l) => s + l.emitted, 0);
    this.log(`[processor] BACKFILL done: watermark ${new Date(wm).toISOString()}, ${emitted} records published, ${this.filtered} outside the range dropped`);
    this.d.onBackfillDone?.({ emitted, filtered: this.filtered, watermark: wm });
  }

  /** Fire and evict in every lane at this watermark. */
  private advanceAll(wm: number) {
    const now = this.now();
    for (const lane of this.lanes.values()) {
      lane.engine.advance(wm, now);
      this.syncCounters(lane);
    }
  }

  /** Windows fire and are evicted inside onEvent too: the metrics follow the engine's own totals. */
  private syncCounters(lane: Lane) {
    for (const [w, n] of Object.entries(lane.engine.firedByWindow)) {
      if (n > (lane.firedSeen[w] ?? 0)) this.d.metrics.fired.labels(w).inc(n - (lane.firedSeen[w] ?? 0));
      lane.firedSeen[w] = n;
    }
    for (const [w, n] of Object.entries(lane.engine.evictedByWindow)) {
      if (n > (lane.evictedSeen[w] ?? 0)) this.d.metrics.evicted.labels(w).inc(n - (lane.evictedSeen[w] ?? 0));
      lane.evictedSeen[w] = n;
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
      this.checkRecovered(lane);
    }
    const partial = this.lanes.size < offsets.length;
    this.d.metrics.watermarkPartial.set(partial ? 1 : 0);
    if (partial && !this.d.store && !this.partialWarned) {
      this.partialWarned = true;
      logger.warn(
        `[processor] WARNING: this instance owns ${this.lanes.size} of ${offsets.length} partitions of ${this.topic} and CHECKPOINT_ENABLED=false: its watermark ignores the others' event time (watermarks are shared through the checkpoints). Run ONE processor per group without checkpoints.`,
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
      m.pendingEmits.labels(String(lane.partition)).set(this.outboxSize(lane));
      m.dedupEntries.labels(String(lane.partition)).set(st.dedup?.entries ?? 0);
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

  // --- checkpoints, restore, rebalance (S4-F5) --------------------------------------------------------------------

  private crash(point: CrashPointName, rows?: number) {
    this.d.faults?.hit(point, { rows });
  }

  private newLane(p: number, engine: WindowEngine): Lane {
    return {
      partition: p,
      engine,
      batches: 0,
      deadLetters: 0,
      sideOutput: 0,
      rebuiltAt: new Date().toISOString(),
      outbox: { letters: [], late: [] },
      flushing: false,
      publishedWm: Number.NEGATIVE_INFINITY,
      backpressured: false,
      flushErrors: 0,
      emitted: 0,
      coalescedSeen: 0,
      firedSeen: { ...engine.firedByWindow },
      evictedSeen: { ...engine.evictedByWindow },
      checkpointId: null,
      lastCheckpointAt: 0,
      checkpoints: 0,
      fenced: false,
    };
  }

  private freshEngine(p: number) {
    return new WindowEngine(p, this.cfg.windows, { maxKeys: this.cfg.maxKeysPerPartition, allowedLatenessMs: this.cfg.allowedLatenessMs, dedup: this.cfg.dedup, dedupHorizonMs: this.cfg.dedupHorizonMs, dedupMaxIds: this.cfg.dedupMaxIds });
  }

  private fail(message: string) {
    if (this.fatal) return;
    this.fatal = message;
    logger.error(`[processor] FATAL: ${message}`);
    this.d.onFatal?.(message);
  }

  private checkpointDue(l: Lane, now: number): boolean {
    if (!this.d.store || l.fenced || l.checkpointing || l.position === undefined) return false;
    return now - l.lastCheckpointAt >= this.cfg.checkpoint.intervalMs || l.engine.events - this.eventsAt(l) >= this.cfg.checkpoint.everyEvents;
  }

  private eventsAt(l: Lane) {
    return Number(l.checkpointSig?.split('|')[0] ?? 0);
  }

  /** What a checkpoint of this lane would cover; an unchanged lane is not written again. */
  private signature(l: Lane) {
    const c = this.tracker.clock(l.partition);
    return [l.engine.events, l.position, l.engine.pending.size, l.engine.dirtyCount, l.engine.state.size, l.outbox.letters.length, l.outbox.late.length, c?.maxEventTs, c?.idle, l.engine.firedUpToMs].join('|');
  }

  /**
   * One checkpoint of one lane (see the header). Serialized synchronously; the transaction is fenced on the previous
   * checkpoint_id. Never throws: an error is counted and the next tick tries again.
   */
  checkpointLane(lane: Lane, opts: { force?: boolean } = {}): Promise<void> {
    if (lane.checkpointing) return lane.checkpointing;
    const run = this.doCheckpoint(lane, opts).finally(() => {
      lane.checkpointing = undefined;
    });
    lane.checkpointing = run;
    return run;
  }

  private async doCheckpoint(lane: Lane, opts: { force?: boolean }): Promise<void> {
    const store = this.d.store;
    if (!store || lane.fenced || lane.position === undefined) return;
    const now = this.now();
    const sig = this.signature(lane);
    if (!opts.force && sig === lane.checkpointSig) {
      lane.lastCheckpointAt = now; // nothing changed: the rows already say all of it
      return;
    }
    const m = this.d.metrics;
    const t0 = performance.now();
    // --- synchronous from here to encode: the state reflects exactly the offsets below `offset` ---
    const offset = lane.position;
    const clock = this.tracker.clock(lane.partition);
    const maxEventTs = clock?.maxEventTs ?? Number.NEGATIVE_INFINITY;
    const body: CheckpointBody = { engine: lane.engine.toSnapshot(), clock: { maxEventTs }, outbox: { late: lane.outbox.late.slice(), letters: lane.outbox.letters.slice() } };
    const unsent = body.engine.pending.finals.length + body.engine.pending.updates.length + body.outbox.late.length;
    const prev = lane.checkpointId;
    const next = (prev ?? 0) + 1;
    const state = encodeCheckpoint({ processorId: this.cfg.processorId, partition: lane.partition, checkpointId: next, offset, windowsConfigHash: this.configHash, createdAt: new Date(now).toISOString() }, body);
    this.crash('processor:before-checkpoint');
    const wm = Number.isFinite(maxEventTs) ? maxEventTs - this.cfg.watermark.outOfOrdernessMs : null;
    let outcome: 'ok' | 'fenced';
    try {
      outcome = await store.write({ partition: lane.partition, prev, next, offset, watermarkMs: wm, maxEventTs: Number.isFinite(maxEventTs) ? maxEventTs : null, idle: clock?.idle ?? false, owner: this.owner, format: CHECKPOINT_FORMAT, state });
    } catch (e) {
      m.checkpoints.labels('error').inc();
      lane.lastCheckpointError = { at: new Date().toISOString(), message: (e as Error).message };
      this.log(`[processor] p${lane.partition}: checkpoint failed (kept trying on the next tick): ${(e as Error).message}`);
      return;
    }
    if (outcome === 'fenced') {
      m.checkpoints.labels('fenced').inc();
      this.fence(lane, `checkpoint ${prev} -> ${next} touched 0 rows`);
      return;
    }
    m.checkpoints.labels('ok').inc();
    m.checkpointDuration.observe((performance.now() - t0) / 1000);
    m.checkpointSize.labels(String(lane.partition)).set(state.length);
    if (lane.lastCheckpointAt > 0) m.checkpointInterval.observe((now - lane.lastCheckpointAt) / 1000);
    lane.checkpointId = next;
    lane.lastCheckpointAt = now;
    lane.checkpointSig = sig;
    lane.checkpoints++;
    lane.lastCheckpointError = undefined;
    if (unsent > 0) this.crash('processor:after-checkpoint-before-emit', unsent);
    // The group offset, for the lag metric only (never read back): async, errors ignored.
    try {
      void Promise.resolve(this.consumer.commitOffsets([{ topic: this.topic, partition: lane.partition, offset }])).catch(() => undefined);
    } catch {
      /* not assigned any more */
    }
  }

  /** A newer owner wrote this partition's checkpoint: stop processing it (zombie after a rebalance). */
  private fence(lane: Lane, why: string) {
    lane.fenced = true;
    lane.outbox.letters.length = 0;
    lane.outbox.late.length = 0;
    lane.engine = this.freshEngine(lane.partition);
    this.tracker.remove(lane.partition);
    try {
      this.consumer.pause([{ topic: this.topic, partitions: [lane.partition] }]);
    } catch {
      /* revoked */
    }
    logger.error(`[processor] p${lane.partition}: FENCED (${why}): another instance owns it now; state dropped, partition paused`);
  }

  /** Restore -> caught up: record the recovery time and the records replayed. */
  private checkRecovered(lane: Lane) {
    const r = lane.recovery;
    if (!r || r.doneMs !== undefined || lane.position === undefined || BigInt(lane.position) < r.target) return;
    r.doneMs = this.now() - r.startedAt;
    this.d.metrics.recoveryDuration.observe(r.doneMs / 1000);
    const replayed = Number(r.target - r.from);
    if (replayed > 0) this.d.metrics.replayedEvents.inc(replayed);
    const slo = r.doneMs > this.cfg.checkpoint.recoverySloMs ? ` (over RECOVERY_SLO_MS ${this.cfg.checkpoint.recoverySloMs})` : '';
    this.log(`[processor] p${lane.partition}: recovered in ${r.doneMs} ms, ${replayed} record(s) replayed from offset ${r.from}${slo}`);
  }

  /** The other instances' partitions enter the global minimum with their last checkpointed watermark. */
  private async shareWatermarks() {
    this.lastShareAt = this.now();
    if (!this.d.store || this.topicPartitions === undefined) return;
    let rows;
    try {
      rows = await this.d.store.watermarks();
    } catch (e) {
      this.log(`[processor] watermark sharing: cannot read processor_checkpoint (${(e as Error).message}); keeping the last values`);
      return;
    }
    const byP = new Map(rows.map((r) => [r.partition, r]));
    for (let p = 0; p < this.topicPartitions; p++) {
      if (this.lanes.has(p)) continue;
      const r = byP.get(p);
      this.tracker.setRemote(p, r?.watermarkMs ?? Number.NEGATIVE_INFINITY, r?.idle ?? false);
    }
  }

  /** The start offset of a partition without a checkpoint (PROCESSOR_START), as a concrete offset. */
  private async startOffset(p: number): Promise<string> {
    const o = (await this.admin!.fetchTopicOffsets(this.topic)).find((x) => x.partition === p);
    if (!o) throw new Error(`partition ${p} not found on ${this.topic}`);
    if (this.cfg.start === 'latest') return String(o.high);
    if (this.cfg.start === 'timestamp') {
      const t = this.startOffsets.get(p);
      return t === undefined || Number(t) < 0 ? String(o.high) : t;
    }
    return String(o.low);
  }

  /** Assignment of one partition: restore its checkpoint (claimed) or start fresh. Returns its lane and offset. */
  private async restoreLane(p: number): Promise<{ lane: Lane; offset: string }> {
    const m = this.d.metrics;
    const startedAt = this.now();
    const store = this.d.store;
    if (!store) {
      const lane = this.newLane(p, this.freshEngine(p));
      const offset = await this.startOffset(p);
      lane.position = offset;
      this.tracker.add(p, this.now());
      m.rebuilds.inc();
      return { lane, offset };
    }
    // Load + claim. A claim can lose to the PREVIOUS owner's final checkpoint still in flight after its revoke
    // timeout (a legitimate write, one id further): reload and claim again a few times before concluding that
    // another live instance owns the partition.
    let row = await store.load(p); // CorruptCheckpointError: fatal (caller)
    let claimed: number | null = null;
    for (let attempt = 0; row && attempt < 5; attempt++) {
      claimed = await store.claim(p, row.checkpointId, this.owner);
      if (claimed !== null) break;
      await new Promise((r) => setTimeout(r, 200 * (attempt + 1)));
      row = await store.load(p);
    }
    const fresh = async (prev: number | null, outcome: string) => {
      const lane = this.newLane(p, this.freshEngine(p));
      lane.checkpointId = prev;
      const offset = await this.startOffset(p);
      lane.position = offset;
      this.tracker.add(p, this.now());
      m.restores.labels(outcome).inc();
      m.rebuilds.inc();
      return { lane, offset };
    };
    if (!row) return fresh(null, 'fresh');
    let decoded: ReturnType<typeof decodeCheckpoint>;
    try {
      decoded = decodeCheckpoint(row.state);
    } catch (e) {
      if (e instanceof CheckpointFormatError) throw new CorruptCheckpointError(`${this.cfg.processorId} p${p}: ${e.message}`);
      throw e;
    }
    if (claimed === null) {
      m.restores.labels('fenced').inc();
      const lane = this.newLane(p, this.freshEngine(p));
      lane.position = row.offset;
      this.fence(lane, `claim of checkpoint ${row.checkpointId} lost to another instance (5 attempts)`);
      return { lane, offset: row.offset };
    }
    if (decoded.header.windowsConfigHash !== this.configHash) {
      const msg = `p${p}: checkpoint ${row.checkpointId} was written with another window config (hash ${decoded.header.windowsConfigHash}, now ${this.configHash}: windows, lateness or value field changed)`;
      if (this.cfg.checkpoint.onConfigChange === 'refuse') {
        m.restores.labels('refused').inc();
        throw new ConfigChangeRefused(`${msg}. Refusing to restore: a config change is a backfill (docs/runbooks/processor-recovery.md); ON_CONFIG_CHANGE=reset rebuilds from PROCESSOR_START instead.`);
      }
      this.log(`[processor] ${msg}: ON_CONFIG_CHANGE=reset, rebuilding from PROCESSOR_START=${this.cfg.start}`);
      return fresh(claimed, 'reset');
    }
    const { body } = decoded;
    const lane = this.newLane(p, WindowEngine.fromSnapshot(body.engine, this.cfg.windows, { maxKeys: this.cfg.maxKeysPerPartition, allowedLatenessMs: this.cfg.allowedLatenessMs, dedup: this.cfg.dedup }));
    lane.outbox.late.push(...body.outbox.late);
    lane.outbox.letters.push(...body.outbox.letters);
    lane.checkpointId = claimed;
    lane.position = row.offset;
    lane.lastCheckpointAt = this.now();
    lane.checkpointSig = undefined; // the claim changed the id: the next checkpoint writes even if nothing changed
    lane.restoredFrom = { checkpointId: row.checkpointId, offset: row.offset, owner: row.owner, at: new Date().toISOString(), outcome: 'restored' };
    this.tracker.add(p, this.now(), body.clock.maxEventTs);
    const o = (await this.admin!.fetchTopicOffsets(this.topic)).find((x) => x.partition === p);
    if (o && BigInt(row.offset) < BigInt(o.low)) {
      logger.error(`[processor] p${p}: WARNING: checkpoint offset ${row.offset} is below the log start ${o.low} (retention deleted records never processed): those events are missing from the aggregates`);
    }
    lane.recovery = { startedAt, from: BigInt(row.offset), target: o ? BigInt(o.high) : BigInt(row.offset) };
    m.restores.labels('restored').inc();
    return { lane, offset: row.offset };
  }

  private async onRebalance(err: { code: number }, assignment: TopicPartition[]): Promise<TopicPartition[] | undefined> {
    const parts = assignment.filter((tp) => tp.topic === this.topic).map((tp) => tp.partition);
    if (err.code === RdKafkaErrors.ERR__ASSIGN_PARTITIONS) {
      this.joined = true;
      this.restoring += parts.length;
      this.d.metrics.restoring.set(this.restoring);
      const offsets = new Map<number, string>();
      try {
        for (const p of parts) {
          const { lane, offset } = await this.restoreLane(p);
          this.lanes.set(p, lane);
          offsets.set(p, offset);
        }
        await this.shareWatermarks(); // before any batch: the minimum must include the partitions owned elsewhere
      } catch (e) {
        this.fail(e instanceof CorruptCheckpointError || e instanceof ConfigChangeRefused ? e.message : `cannot restore the assignment ${parts.join(',')}: ${(e as Error).message}`);
        for (const p of parts) this.lanes.delete(p);
        return []; // assign nothing; the process exits (onFatal)
      } finally {
        this.restoring -= parts.length;
        this.d.metrics.restoring.set(this.restoring);
      }
      this.d.metrics.assignedPartitions.set(this.lanes.size);
      const how = (p: number) => {
        const l = this.lanes.get(p)!;
        return l.restoredFrom ? `${p}@${offsets.get(p)} (checkpoint ${l.restoredFrom.checkpointId})` : `${p}@${offsets.get(p)} (${this.d.store ? 'no checkpoint: ' : ''}PROCESSOR_START=${this.cfg.start})`;
      };
      this.log(`[processor] assigned ${parts.map(how).join(', ') || '(none)'}`);
      return assignment.map((tp) => (tp.topic === this.topic && offsets.has(tp.partition) ? { ...tp, offset: Number(offsets.get(tp.partition)) } : tp)) as TopicPartition[];
    }
    if (err.code === RdKafkaErrors.ERR__REVOKE_PARTITIONS) {
      // A final checkpoint of every revoked lane (bounded): the next owner replays less. If it fails, nothing is lost:
      // the next owner restores the previous checkpoint and replays from there.
      const lanes = parts.map((p) => this.lanes.get(p)).filter((l): l is Lane => !!l && !l.fenced);
      if (this.d.store && lanes.length > 0) {
        const done = Promise.all(lanes.map(async (l) => {
          await l.checkpointing;
          await this.checkpointLane(l, { force: true });
        }));
        await Promise.race([done, new Promise((r) => setTimeout(r, this.cfg.checkpoint.revokeTimeoutMs))]);
      }
      for (const p of parts) {
        const l = this.lanes.get(p);
        this.lanes.delete(p);
        const wm = this.tracker.partitionWatermark(p);
        this.tracker.remove(p);
        // Until the next share, a revoked partition keeps holding the minimum with what we knew of it.
        if (this.d.store && l && !l.fenced) this.tracker.setRemote(p, wm, false);
        for (const w of this.cfg.windows) this.d.metrics.stateEntries.labels(String(p), w.name).set(0);
        this.d.metrics.stateBytes.labels(String(p)).set(0);
        this.d.metrics.pendingEmits.labels(String(p)).set(0);
      }
      // v1 (no checkpoints): the next assignment rebuilds everything from the start: event time starts over, so does
      // the watermark. With checkpoints the restored clocks carry on: keep it.
      if (this.lanes.size === 0 && !this.d.store) this.tracker = new WatermarkTracker(this.cfg.watermark);
      this.d.metrics.assignedPartitions.set(this.lanes.size);
      this.log(`[processor] revoked ${parts.join(', ') || '(none)'}: ${this.d.store ? 'checkpointed and dropped' : 'state dropped'}`);
    }
    return undefined;
  }

  private log(s: string) {
    this.d.log(s);
  }
}

export class ConfigChangeRefused extends Error {
  readonly name = 'ConfigChangeRefused';
}
