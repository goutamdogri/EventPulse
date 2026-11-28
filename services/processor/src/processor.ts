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
import type { AggregatePublisher } from './emit.js';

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
  /** Paused because the outbox is too big (MAX_PENDING_EMITS). */
  backpressured: boolean;
  flushErrors: number;
  lastFlushError?: { at: string; message: string };
  emitted: number;
  coalescedSeen: number;
  /** The engine's monotonic fired / evicted totals already added to the metrics. */
  firedSeen: Record<string, number>;
  evictedSeen: Record<string, number>;
}

export interface ProcessorDeps {
  serde: Pick<EventSerde, 'prefetch' | 'decode'>;
  dlq?: { sink: DlqSink; recorder: DlqRecorder };
  late: Pick<LatePublisher, 'publish'>;
  agg: Pick<AggregatePublisher, 'publish'>;
  metrics: ProcessorMetrics;
  log: (s: string) => void;
  now?: () => number;
  /** Backfill mode: the watermark passed BACKFILL_EXIT_AFTER and everything was published. */
  onBackfillDone?: (summary: { emitted: number; filtered: number; watermark: number }) => void;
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
  private lastEarlyAt = 0;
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
        // From here on the batch is MERGED: nothing may throw (see the header).
        const { letters, late } = this.process(lane, messages);
        const last = messages.at(-1);
        if (last) payload.resolveOffset(last.offset); // merged: never deliver these again (see above)
        lane.outbox.letters.push(...letters);
        lane.outbox.late.push(...late);
        lane.batches++;
        if (last) lane.position = String(BigInt(last.offset) + 1n);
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
        emitted: l.emitted,
        built: l.engine.builtByKind,
        coalesced: l.engine.coalesced,
        dirty: l.engine.dirtyCount,
        outbox: { letters: l.outbox.letters.length, late: l.outbox.late.length, aggregates: l.engine.pending.size },
        backpressured: l.backpressured,
        flushErrors: l.flushErrors,
        lastFlushError: l.lastFlushError,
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
      const now = this.now();
      const wm = this.tracker.compute(now);
      this.advanceAll(wm);
      const early = this.cfg.emit.early && now - this.lastEarlyAt >= this.cfg.emit.earlyIntervalMs;
      if (early) this.lastEarlyAt = now;
      this.collectAll(wm, early);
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

  private outboxSize(l: Lane): number {
    return l.outbox.letters.length + l.outbox.late.length + l.engine.pending.size;
  }

  /**
   * Publish the lane's outbox: dead letters, then side-output records, then aggregate records (in EMIT_BATCH_MAX
   * chunks, each acked before the next). Never throws: a failure is counted, kept, and retried by the next flush.
   */
  private async flushLane(lane: Lane): Promise<void> {
    if (lane.flushing) return;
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
      }
      for (;;) {
        const batch = lane.engine.pending.list(this.cfg.emit.batchMax);
        if (batch.length === 0) break;
        const now = this.now();
        const send = this.cfg.backfill ? batch.filter((r) => this.inRange(r.windowStart)) : batch;
        if (send.length > 0) await this.d.agg.publish(send, now);
        lane.engine.pending.ack(batch);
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

  private onRebalance(err: { code: number }, assignment: TopicPartition[]) {
    const parts = assignment.filter((tp) => tp.topic === this.topic).map((tp) => tp.partition);
    if (err.code === RdKafkaErrors.ERR__ASSIGN_PARTITIONS) {
      this.joined = true;
      for (const p of parts) {
        this.lanes.set(p, {
          partition: p,
          engine: new WindowEngine(p, this.cfg.windows, { maxKeys: this.cfg.maxKeysPerPartition, allowedLatenessMs: this.cfg.allowedLatenessMs, dedup: this.cfg.dedup }),
          batches: 0,
          deadLetters: 0,
          sideOutput: 0,
          rebuiltAt: new Date().toISOString(),
          outbox: { letters: [], late: [] },
          flushing: false,
          backpressured: false,
          flushErrors: 0,
          emitted: 0,
          coalescedSeen: 0,
          firedSeen: {},
          evictedSeen: {},
        });
        this.tracker.add(p, this.now());
        // v1: rebuild from the earliest retained record (OFFSET_BEGINNING), whatever the committed offset says; a
        // backfill starts at PROCESSOR_START_AT instead.
        this.consumer.seek({ topic: this.topic, partition: p, offset: this.startOffsets.get(p) ?? '-2' });
        this.d.metrics.rebuilds.inc();
      }
      this.d.metrics.assignedPartitions.set(this.lanes.size);
      this.log(`[processor] assigned ${parts.join(', ') || '(none)'}: rebuilding from ${this.cfg.start === 'timestamp' ? `PROCESSOR_START_AT` : 'the earliest offset'}`);
    } else if (err.code === RdKafkaErrors.ERR__REVOKE_PARTITIONS) {
      for (const p of parts) {
        this.lanes.delete(p);
        this.tracker.remove(p);
        for (const w of this.cfg.windows) this.d.metrics.stateEntries.labels(String(p), w.name).set(0);
        this.d.metrics.stateBytes.labels(String(p)).set(0);
        this.d.metrics.pendingEmits.labels(String(p)).set(0);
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
