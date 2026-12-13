// S5-F7 (step 8b): the rule engine at runtime.
//
// Stage 7 step 6c (S7-F4, ADR 0032): no leader any more. Every instance is a normal member of the consumer group and
// owns the aggregates.out partitions assigned to it. The processor puts every record of a tenant on ONE partition
// (murmur2(tenant) mod P), so the owner of that partition sees every partial of the tenant's windows and evaluates
// the tenant's rules; the other instances skip them (Evaluator.tick `owns`). On assignment an instance claims the
// partitions (rule_engine_owners: a new token, generation + 1, on every shard) and reloads the rules' states from
// Postgres; on revocation it forgets their windows. Every write transaction checks the claims first (FencedError: a
// zombie owner after a rebalance cannot commit), on top of the optimistic state updates and the transitions' primary
// key (ADR 0018), the second line of defense.
//
//   aggregates.out (assigned partitions, offsets from rule_engine_offsets)
//     -> Assembler (tenant windows, latest version per src_partition) + EvalWatermark
//     -> tick: Evaluator walks every rule over its closed windows (packages/rules state machine)
//     -> one Postgres transaction: alert_transitions (new ones) + alerts rows        [crash: after-eval-before-tx]
//        S6-F5 (step 5c): one transaction PER SHARD (the tenant's placement), each with that shard's offsets
//        (the low water once the closed windows are retired)                         [crash: between-shard-commits]
//     -> retire the closed windows                                                   [crash: after-tx-before-offset]
//     -> Redis mirror (best effort)                                                  [crash: after-offset]
//   config.changed (kind=rule) -> reload that rule; a full reload every RULE_FULL_RELOAD_MS
//
// Everything that touches the in-memory state runs one at a time (serial()): batches, timer ticks, rule changes.
// A failed write leaves memory as it was (the Evaluator only adopts a tick after it is persisted); a conflicting
// write reloads the states from Postgres, and the next tick redoes the work (replayed windows are duplicates).
import { randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import type { Redis } from 'ioredis';
import type { FaultInjector } from '@eventpulse/fault-injector';
import { AGG_KIND_WATERMARK, KafkaJS, RdKafkaErrors, createKafka, tenantPartition } from '@eventpulse/kafka-config';
import type { Consumer } from '@eventpulse/kafka-config';
import { HEADER_KIND } from '@eventpulse/outbox';
import type { ConfigChangedSerde } from '@eventpulse/outbox';
import type { RecordSerde } from '@eventpulse/schema';
import { Assembler, EvalWatermark, tenantOfSeries } from './assembler.js';
import type { AggregateRecord } from './assembler.js';
import { Evaluator } from './evaluator.js';
import type { StateWrite, TenantTransition } from './evaluator.js';
import type { EngineConfig } from './config.js';
import type { EngineMetrics } from './metrics.js';
import { FencedError, StateConflictError } from './store.js';
import type { ActionOutbox, EngineStore, Fence, PersistResult } from './store.js';
import { planActions } from './actions.js';
import { logger } from './log.js';
import { isSampled, traceBatch, traceContextOf } from '@eventpulse/kafka-config';

type TopicPartition = { topic: string; partition: number; offset?: number };

export interface EngineDeps {
  /** RuleStore (one database) or ShardedRuleStore (S6-F5: the shards). */
  store: EngineStore;
  metrics: EngineMetrics;
  faults: FaultInjector;
  serde: RecordSerde<AggregateRecord>;
  configSerde: ConfigChangedSerde;
  redis: Redis | null;
  /** S5-F8: where actions go (outbox) and the per-tenant action rate; null = no actions (tests of 8b only). */
  actions: { outbox: ActionOutbox; allow(tenant: string): Promise<boolean> } | null;
  log: (s: string) => void;
  now?: () => number;
  /** Step 6c: this instance in rule_engine_owners (default: host-pid). */
  ownerId?: string;
  /** S6-F5: config.changed kind=ring (its Kafka header): the action limiter's ring follower re-reads the directory now. */
  onRingChanged?: () => void;
  /** S6-F5 (step 5c): config.changed kind=shard_map (header version = the map epoch): the shard router refreshes. */
  onShardMapChanged?: (epoch: number | null) => void;
}

export class RuleEngine {
  readonly asm: Assembler;
  readonly wm: EvalWatermark;
  readonly evaluator: Evaluator;
  private consumer: Consumer | null = null;
  private configConsumer: Consumer | null = null;
  private chain: Promise<unknown> = Promise.resolve();
  /** next offset after the last record processed, per partition */
  private readonly positions = new Map<number, bigint>();
  private readonly savedOffsets = new Map<number, bigint>();
  private readonly assigned = new Set<number>();
  /** Step 6c: revoked or fenced, not assigned again since: their late batches are dropped. */
  private readonly revoked = new Set<number>();
  /** Step 6c: partition -> the claim token held (checked in every write transaction). */
  private readonly claims: Fence = new Map();
  /** Step 6c: partition -> the claim generation reached (debug). */
  private readonly generations = new Map<number, number>();
  /** Step 6c: partitions of the topic (tenantPartition); read at start. */
  private partitionCount = 0;
  /** Step 6c: partitions gained since the last tick: their tenants' rule states are reloaded before it evaluates. */
  private readonly gained = new Set<number>();
  /** Step 6c: per owned partition, the evaluation watermark its saved offset was written at (the previous owner's). */
  private readonly resumeWm = new Map<number, number | null>();
  readonly ownerId: string;
  /** DEBUG (/debug/hold): the next write with transitions waits until then. */
  holdUntil = 0;
  private timers: NodeJS.Timeout[] = [];
  /** When the evaluation watermark reached each value (bounded): the watermark basis of the lag metric. */
  private readonly wmHistory: { wm: number; at: number }[] = [];
  private readonly now: () => number;
  running = false;
  rulesReady = false;
  /** The config.changed consumer has its assignment (changes from now on are seen). */
  configReady = false;
  lastError: string | null = null;
  readonly counts = { records: 0, ticks: 0, transitions: 0, conflicts: 0, writeErrors: 0, undecodable: 0, actions: 0, suppressedActions: 0, fenced: 0, misplaced: 0 };

  constructor(
    readonly cfg: EngineConfig,
    private readonly d: EngineDeps,
  ) {
    this.now = d.now ?? Date.now;
    this.ownerId = d.ownerId ?? `${hostname()}-${process.pid}`;
    this.asm = new Assembler(cfg.maxOpenWindows);
    this.wm = new EvalWatermark(cfg.idlePartitionMs);
    this.evaluator = new Evaluator(cfg.graceMs, cfg.maxGapWindows);
  }

  /** Everything that reads or changes engine state, one at a time. */
  private serial<T>(fn: () => Promise<T>): Promise<T> {
    const p = this.chain.then(fn, fn);
    this.chain = p.catch(() => undefined);
    return p;
  }

  private get tenants(): string[] | undefined {
    return this.cfg.tenants.length > 0 ? this.cfg.tenants : undefined;
  }

  async start(): Promise<void> {
    this.running = true;
    await this.serial(async () => {
      const rows = await this.d.store.loadRules(this.tenants);
      this.evaluator.seedPersisted(await this.d.store.loadStates());
      for (const r of rows) if (r.rule) this.evaluator.upsert(r.rule);
      this.d.metrics.reloads.labels('start').inc();
      this.d.metrics.rulesLoaded.set(this.evaluator.rulesLoaded);
      this.rulesReady = true;
      await this.mirrorAll();
      this.d.log(`[rule-engine] ${this.ownerId}: ${this.evaluator.rulesLoaded} rules loaded${this.tenants ? ` (tenants ${this.tenants.join(',')})` : ''}`);
    });
    await this.startConsumer();
    await this.startConfigConsumer();
    this.timers.push(setInterval(() => void this.serial(() => this.tick('timer')).catch((e) => this.fail(e)), this.cfg.tickMs));
    this.timers.push(setInterval(() => void this.fullReload().catch((e) => this.fail(e)), this.cfg.fullReloadMs));
    // The mirror is ephemeral (Redis restarted, a key evicted or deleted): copy every state from Postgres again. In
    // the serial queue, so it never interleaves with a tick: what it copies is the latest committed state.
    if (this.d.redis && this.cfg.mirrorRefreshMs > 0) {
      this.timers.push(setInterval(() => void this.serial(() => this.mirrorAll()).catch((e) => this.fail(e)), this.cfg.mirrorRefreshMs));
    }
  }

  private fail(e: unknown) {
    this.lastError = (e as Error).message;
    logger.error(`[rule-engine] ${(e as Error).stack ?? e}`);
  }

  private async startConsumer(): Promise<void> {
    const admin = createKafka(this.cfg.kafka).admin();
    await admin.connect();
    const highs = new Map((await admin.fetchTopicOffsets(this.cfg.topic)).map((o: any) => [Number(o.partition), BigInt(o.high)]));
    await admin.disconnect();
    this.partitionCount = highs.size;
    this.consumer = createKafka(this.cfg.kafka).consumer({
      kafkaJS: { groupId: this.cfg.groupId, fromBeginning: true, autoCommit: false, partitionAssigners: [KafkaJS.PartitionAssigners.roundRobin], allowAutoTopicCreation: false },
      'js.consumer.max.batch.size': this.cfg.maxBatch,
      'session.timeout.ms': this.cfg.sessionTimeoutMs,
      'heartbeat.interval.ms': this.cfg.heartbeatIntervalMs,
      rebalance_cb: (err: { code: number }, assignment: TopicPartition[]) => this.onRebalance(err, assignment, highs),
    } as any);
    await this.consumer.connect();
    await this.consumer.subscribe({ topics: [this.cfg.topic] });
    await this.consumer.run({
      eachBatchAutoResolve: false,
      eachBatch: async (payload: any) => {
        const { batch } = payload;
        if (batch.messages.length === 0) return;
        await this.serial(() => this.onBatch(batch.partition, batch.messages));
        payload.resolveOffset(batch.messages.at(-1).offset);
      },
    });
  }

  private async onRebalance(err: { code: number }, assignment: TopicPartition[], highs: Map<number, bigint>): Promise<TopicPartition[] | undefined> {
    const parts = assignment.filter((tp) => tp.topic === this.cfg.topic).map((tp) => tp.partition);
    if (err.code === RdKafkaErrors.ERR__ASSIGN_PARTITIONS) {
      // step 6c: claim first (a zombie's write after this point is fenced), THEN read where to resume: whatever the
      // previous owner committed before the claim is in the offsets read here
      const token = `${this.ownerId}#${randomUUID().slice(0, 8)}`;
      const gens = parts.length > 0 ? await this.d.store.claim(parts, this.ownerId, token) : undefined;
      const saved = await this.d.store.loadOffsets();
      const savedWm = parts.length > 0 ? await this.d.store.loadEvalWatermarks() : new Map<number, number | null>();
      // step 6c: the high watermarks NOW (rebalances happen long after the start): "nothing to read" must be current
      const ends = parts.length > 0 ? await this.highWatermarks().catch(() => highs) : highs;
      await this.serial(async () => {
        for (const p of parts) {
          this.assigned.add(p);
          this.revoked.delete(p);
          this.claims.set(p, token);
          if (gens) this.generations.set(p, gens.get(p) ?? 0);
          this.savedOffsets.delete(p);
          const from = saved.has(p) ? BigInt(saved.get(p)!) : 0n;
          if (saved.has(p)) this.savedOffsets.set(p, from);
          this.resumeWm.set(p, savedWm.get(p) ?? null);
          this.gained.add(p);
          this.wm.assign(p, this.now(), from >= (ends.get(p) ?? 0n));
        }
        if (parts.length > 0) {
          this.wm.rewind();
          this.d.metrics.claims.inc(parts.length);
        }
        this.ownedChanged();
      });
      this.d.log(`[rule-engine] ${this.ownerId} assigned ${parts.map((p) => `${p}@${saved.get(p) ?? 'start'}(gen ${this.generations.get(p) ?? '?'})`).join(', ')}`);
      return assignment.map((tp) => (tp.topic === this.cfg.topic && saved.has(tp.partition) ? { ...tp, offset: Number(saved.get(tp.partition)) } : tp));
    }
    if (err.code === RdKafkaErrors.ERR__REVOKE_PARTITIONS) {
      await this.serial(async () => this.dropPartitions(parts, 'revoked'));
    }
    return undefined;
  }

  private async highWatermarks(): Promise<Map<number, bigint>> {
    const admin = createKafka(this.cfg.kafka).admin();
    await admin.connect();
    try {
      return new Map((await admin.fetchTopicOffsets(this.cfg.topic)).map((o: any) => [Number(o.partition), BigInt(o.high)]));
    } finally {
      await admin.disconnect().catch(() => undefined);
    }
  }

  /** Step 6c: revoked (or fenced): stop owning these partitions; their windows are re-read by the next owner. */
  private dropPartitions(parts: number[], why: 'revoked' | 'fenced'): void {
    for (const p of parts) {
      this.assigned.delete(p);
      this.revoked.add(p);
      this.claims.delete(p);
      this.generations.delete(p);
      this.resumeWm.delete(p);
      this.gained.delete(p);
      this.wm.revoke(p);
      this.positions.delete(p);
      this.savedOffsets.delete(p);
    }
    const dropped = this.asm.dropPartitions(parts);
    this.ownedChanged();
    this.d.metrics.openWindows.set(this.asm.openWindows);
    this.d.log(`[rule-engine] ${this.ownerId} ${why} ${parts.join(', ')} (${dropped} open windows dropped)`);
  }

  private ownedChanged(): void {
    this.d.metrics.assignedPartitions.set(this.assigned.size);
  }

  /** Step 6c: the partitions this instance owns. */
  get ownedPartitions(): number {
    return this.assigned.size;
  }

  /** Step 6c: does this instance evaluate the tenant's rules (does it own the tenant's aggregates.out partition)? */
  owns(tenantId: string): boolean {
    if (this.partitionCount === 0) return false;
    return this.assigned.has(this.partitionOf(tenantId));
  }

  private partitionOf(tenantId: string): number {
    return this.partitionCount === 0 ? -1 : tenantPartition(tenantId, this.partitionCount);
  }

  /** Step 6c: the claims of every partition owned (each write transaction checks them). */
  private fence(): Fence {
    return new Map(this.claims);
  }

  private async startConfigConsumer(): Promise<void> {
    this.configConsumer = createKafka(this.cfg.kafka).consumer({
      // step 6c: one group per instance (every instance sees every change); no commits, so the group leaves nothing
      // behind when the instance goes (it always starts at the end offsets, below)
      kafkaJS: { groupId: this.cfg.configGroupId, fromBeginning: false, autoCommit: false, allowAutoTopicCreation: false },
      // No gap between the start-up load and the first event read: on assignment, pin the start to the topic's end
      // offsets as read NOW, then reload every rule. A change published before that read is in the reload; one
      // published after it is consumed. ("latest" alone is resolved later, at the first fetch: a change in between
      // was missed, seen as a flaky reload test.)
      rebalance_cb: async (err: { code: number }, assignment: TopicPartition[]) => {
        if (err.code !== RdKafkaErrors.ERR__ASSIGN_PARTITIONS) return undefined;
        if (this.configReady) return assignment;
        const admin = createKafka(this.cfg.kafka).admin();
        let ends = new Map<number, number>();
        try {
          await admin.connect();
          ends = new Map((await admin.fetchTopicOffsets(this.cfg.configTopic)).map((o: any) => [Number(o.partition), Number(o.high)]));
        } finally {
          await admin.disconnect().catch(() => undefined);
        }
        this.configReady = true;
        void this.fullReload().catch((e) => this.fail(e));
        return assignment.map((tp) => (ends.has(tp.partition) ? { ...tp, offset: ends.get(tp.partition) } : tp));
      },
    } as any);
    await this.configConsumer.connect();
    await this.configConsumer.subscribe({ topics: [this.cfg.configTopic] });
    await this.configConsumer.run({
      eachMessage: async ({ message }: any) => {
        const kind = message.headers?.[HEADER_KIND]?.toString();
        if (kind === 'ring') return this.d.onRingChanged?.(); // S6-F5: the directory's ring change, no decoding needed
        if (kind === 'shard_map') {
          const v = Number(message.headers?.version?.toString());
          return this.d.onShardMapChanged?.(Number.isFinite(v) ? v : null);
        }
        if (kind !== undefined && kind !== 'rule') return; // skip without decoding
        if (!message.value) return;
        let e;
        try {
          e = await this.d.configSerde.decode(message.value);
        } catch (x) {
          this.d.log(`[rule-engine] config.changed not decodable: ${(x as Error).message}`);
          return;
        }
        if (e.kind !== 'rule' || !e.entityId) return;
        if (this.tenants && !this.tenants.includes(e.tenantId)) return;
        await this.ruleChanged(e.entityId, 'config_changed');
      },
    });
  }

  /** One batch of one partition: decode, assemble, then evaluate. Never throws for a bad record. */
  private async onBatch(partition: number, messages: { offset: string; value: Buffer | null; headers?: Record<string, unknown> }[]): Promise<void> {
    // step 6c: a batch fetched before a revocation (or a fence), delivered after it: not ours any more (the next owner
    // reads it). NOT "not in assigned": the client delivers the first batches of an assignment before the (async)
    // assign callback has finished claiming; those are assembled, and evaluated once the claim is in place.
    if (this.revoked.has(partition)) return;
    const now = this.now();
    await this.d.serde.prefetch(messages.map((m) => m.value)); // registry down: throws, the batch comes again (nothing applied)
    for (const m of messages) {
      const offset = BigInt(m.offset);
      this.positions.set(partition, offset + 1n);
      this.counts.records++;
      if (!m.value) continue;
      let r: AggregateRecord;
      try {
        r = this.d.serde.decode(m.value);
      } catch {
        this.counts.undecodable++;
        this.d.metrics.records.labels('undecodable').inc();
        continue;
      }
      // the processor's watermark punctuation (AGG_KIND_WATERMARK): moves this partition's watermark, nothing else
      if (r.kind === AGG_KIND_WATERMARK) {
        this.d.metrics.records.labels('watermark').inc();
        this.wm.seen(partition, r.watermark_ms === null ? null : Number(r.watermark_ms), now);
        continue;
      }
      // step 6c: a record off its tenant's partition (written before tenant partitioning): fine with one engine
      // owning every partition; the migration runbook drains them before scaling out
      if (this.partitionCount > 0 && tenantPartition(r.tenant_id, this.partitionCount) !== partition) {
        this.counts.misplaced++;
        this.d.metrics.misplaced.inc();
      }
      this.rememberTrace(r.tenant_id, m.headers);
      const outcome = this.asm.add(normalize(r), partition, offset);
      this.d.metrics.records.labels(outcome).inc();
      if (outcome === 'late') this.d.metrics.lateUpdates.inc();
      this.wm.seen(partition, r.watermark_ms === null ? null : Number(r.watermark_ms), now);
    }
    await this.tick('batch');
  }

  /** S7-F8 (step 2b): the trace context of the last sampled aggregate per tenant (at most 1000 tenants). */
  private readonly traces = new Map<string, Record<string, unknown>>();

  private rememberTrace(tenantId: string, headers: Record<string, unknown> | undefined): void {
    if (!headers || !isSampled(traceContextOf(headers))) return;
    this.traces.delete(tenantId);
    this.traces.set(tenantId, { traceparent: headers.traceparent, ...(headers.tracestate ? { tracestate: headers.tracestate } : {}) });
    if (this.traces.size > 1000) this.traces.delete(this.traces.keys().next().value!);
  }

  /** Evaluate every closed window; persist; retire; save offsets. */
  private async tick(trigger: 'batch' | 'timer' | 'reload'): Promise<void> {
    if (!this.rulesReady) return;
    if (this.gained.size > 0) {
      // step 6c: the tenants of the partitions just gained: their rules' states as the previous owner committed them
      // (the rules this instance kept owning keep their in-memory cursors)
      const gained = new Set(this.gained);
      this.gained.clear();
      this.evaluator.reset(await this.d.store.loadStates(), (t) => gained.has(this.partitionOf(t)));
    }
    const now = this.now();
    const evalWm = this.wm.value(now, this.assigned);
    this.d.metrics.openWindows.set(this.asm.openWindows);
    if (evalWm === null) return;
    this.d.metrics.evalWatermark.set(evalWm);
    const lastWm = this.wmHistory.at(-1);
    if (!lastWm || evalWm > lastWm.wm) {
      this.wmHistory.push({ wm: evalWm, at: now });
      if (this.wmHistory.length > 1_000) this.wmHistory.splice(0, this.wmHistory.length - 1_000);
    }
    this.d.metrics.ticks.labels(trigger).inc();
    this.counts.ticks++;
    const res = this.evaluator.tick(this.asm, evalWm, (t) => this.owns(t), (t) => this.resumeWm.get(this.partitionOf(t)) ?? null);
    if (res.transitions.length > 0 || res.writes.length > 0) this.d.faults.hit('rule-engine:after-eval-before-tx', { rows: res.transitions.length });
    let inserted: TenantTransition[];
    // step 6c: only the owned tenants' windows retire (the others' wait for their partition's claim, or are dropped
    // with it on revocation)
    const closedByTime = this.evaluator.closedForRetire(evalWm);
    const closed = (series: string, start: number, end: number) => closedByTime(series, start, end) && this.owns(tenantOfSeries(series));
    const offsets = this.offsetsToSave(closed);
    try {
      // S7-F8 (step 2b): the write (transitions, actions, their outbox rows) continues the trace of the last sampled
      // aggregate of a tenant it fires for; the relay carries it to actions.pending, the notifier to the webhook
      const traced = res.transitions.map((t) => this.traces.get(t.tenant_id)).find((h) => h !== undefined);
      inserted = (await traceBatch('rule-engine.evaluate', traced ? [traced] : [], () => this.write(res.transitions, res.writes, offsets, evalWm), { 'ep.rule.transitions': res.transitions.length })).transitions;
    } catch (e) {
      if (e instanceof FencedError) {
        await this.onFenced(e, res.evaluated);
        return;
      }
      if (e instanceof StateConflictError) {
        this.counts.conflicts++;
        this.d.metrics.evaluations.labels('conflict').inc(res.evaluated);
        this.evaluator.reset(await this.d.store.loadStates());
        this.d.log(`[rule-engine] ${e.message}: states reloaded, the next tick redoes it`);
        return;
      }
      this.counts.writeErrors++;
      this.d.metrics.evaluations.labels('error').inc(res.evaluated);
      throw e;
    }
    this.evaluator.commit(res);
    this.d.metrics.evaluations.labels('ok').inc(res.evaluated);
    for (const [k, v] of Object.entries(res.suppressed)) if (v > 0) this.d.metrics.suppressed.labels(k).inc(v);
    if (res.gapSkipped > 0) this.d.metrics.gapSkipped.inc(res.gapSkipped);
    this.countTransitions(inserted);
    for (const end of res.evaluatedEnds) {
      this.d.metrics.evaluationLag.labels('window_end').observe(Math.max(0, now - end) / 1000);
      // watermark: from the moment the evaluation watermark closed the window to its evaluation (the engine's own delay)
      const closedAt = this.wmHistory.find((h) => h.wm >= end + this.cfg.graceMs)?.at ?? now;
      this.d.metrics.evaluationLag.labels('watermark').observe(Math.max(0, now - closedAt) / 1000);
    }
    this.asm.retire(closed, (w) => {
      const cls = w.partials > 1 ? 'hot' : 'normal';
      this.d.metrics.partialsPerWindow.labels(cls).observe(w.partials);
      if (w.mergeLagMs !== null) this.d.metrics.mergeLag.labels(cls).observe(w.mergeLagMs / 1000);
    });
    this.d.metrics.openWindows.set(this.asm.openWindows);
    if (res.transitions.length > 0 || res.writes.length > 0) this.d.faults.hit('rule-engine:after-tx-before-offset', { rows: inserted.length });
    if (this.offsetsSaved(offsets)) this.d.faults.hit('rule-engine:after-offset');
    await this.mirror(res.writes);
  }

  /**
   * One transaction for transitions, states and (S5-F8) the actions of the FIRING / RESOLVED ones with their outbox
   * rows. The action rate is decided before (Redis); only NEW transitions get an action row (store.persist).
   */
  private async write(transitions: TenantTransition[], writes: StateWrite[], offsets: Map<number, bigint>, evalWm: number | null = null): Promise<PersistResult> {
    // DEBUG only (/debug/hold, step 6c tests): hold this write (a GC pause / a stalled process, the zombie scenario)
    const hold = this.holdUntil - this.now();
    if (hold > 0 && (transitions.length > 0 || writes.length > 0)) {
      this.holdUntil = 0;
      this.d.log(`[rule-engine] ${this.ownerId}: write held ${hold} ms (debug)`);
      await new Promise((r) => setTimeout(r, hold));
    }
    const a = this.d.actions;
    const planned = a ? await planActions(transitions, (t) => a.allow(t), this.now()) : [];
    const r = await this.d.store.persist(transitions, writes, planned, a?.outbox, () => this.d.faults.hit('rule-engine:after-tx-before-commit', { rows: transitions.length }), offsets, this.fence(), evalWm);
    const m = this.d.metrics;
    if (r.actions.pending.length > 0) m.actions.labels('pending').inc(r.actions.pending.length);
    if (r.actions.storm.length > 0) m.actions.labels('storm').inc(r.actions.storm.length);
    if (r.actions.suppressed.length > 0) m.actions.labels('suppressed').inc(r.actions.suppressed.length);
    for (const s of r.actions.suppressed) m.actionsSuppressed.labels(m.tenant(s.tenant_id), 'rate').inc();
    this.counts.actions += r.actions.pending.length + r.actions.storm.length;
    this.counts.suppressedActions += r.actions.suppressed.length;
    return r;
  }

  /** Only transitions that were new rows (a replayed one is a no-op in Postgres and is not counted). */
  private countTransitions(inserted: TenantTransition[]) {
    this.counts.transitions += inserted.length;
    for (const t of inserted) this.d.metrics.transitions.labels(t.transition).inc();
  }

  /**
   * The offsets this tick saves: per assigned partition, the low water once the closed windows are retired (or the
   * position when nothing is open), when it moved. Written INSIDE the tick's transaction(s) (S6-F5 step 5c).
   */
  private offsetsToSave(closed: (series: string, start: number, end: number) => boolean): Map<number, bigint> {
    const out = new Map<number, bigint>();
    for (const p of this.assigned) {
      const lw = this.asm.lowWaterAfter(p, closed);
      const next = lw ?? this.positions.get(p);
      if (next === undefined) continue;
      if (this.savedOffsets.get(p) === next) continue;
      out.set(p, next);
    }
    return out;
  }

  /** After the tick committed: remember the offsets; Kafka's group offsets for lag monitoring only. */
  private offsetsSaved(out: Map<number, bigint>): boolean {
    if (out.size === 0) return false;
    for (const [p, o] of out) this.savedOffsets.set(p, o);
    if (this.consumer) {
      void Promise.resolve(this.consumer.commitOffsets([...out].map(([partition, offset]) => ({ topic: this.cfg.topic, partition, offset: String(offset) })))).catch(() => undefined);
    }
    return true;
  }

  /** config.changed kind=rule, or a full reload, for one rule. */
  ruleChanged(ruleId: string, source: 'config_changed' | 'full'): Promise<void> {
    return this.serial(async () => {
      const row = await this.d.store.loadRule(ruleId);
      const live = row && row.enabled && !row.deleted && row.rule && (!this.tenants || this.tenants.includes(row.tenant_id));
      const r = live ? this.evaluator.upsert(row!.rule!) : this.evaluator.remove(ruleId);
      // Stage 9: a deleted rule's last transitions are followed by its alerts.changed tombstone (store.persist)
      if (!live && (!row || row.deleted)) for (const t of r.transitions) t.ruleDeleted = true;
      await this.applyChange(r.transitions, r.writes);
      this.d.metrics.reloads.labels(source).inc();
      this.d.metrics.rulesLoaded.set(this.evaluator.rulesLoaded);
      if (source === 'config_changed') this.d.log(`[rule-engine] rule ${ruleId} ${live ? 'loaded' : 'removed'} (v${row?.version ?? '-'})`);
    });
  }

  private async applyChange(all: TenantTransition[], allWrites: StateWrite[]): Promise<void> {
    // step 6c: only the owner of the tenant's partition writes (every instance sees the change; the others' memory is
    // reloaded from Postgres when they are assigned the partition)
    const transitions = all.filter((t) => this.owns(t.tenant_id));
    const writes = allWrites.filter((w) => this.owns(w.tenant_id));
    if (transitions.length === 0 && writes.length === 0) return;
    try {
      const r = await this.write(transitions, writes, new Map()); // a rule change: no offsets move
      this.evaluator.markPersisted(writes);
      this.countTransitions(r.transitions);
      await this.mirror(writes);
    } catch (e) {
      if (e instanceof FencedError) return this.onFenced(e, 0);
      if (!(e instanceof StateConflictError)) throw e;
      this.evaluator.reset(await this.d.store.loadStates());
    }
  }

  /**
   * Step 6c: a write was fenced: another instance claimed some of our partitions (a rebalance while this one was paused
   * or slow; Kafka's revocation reaches us later, or never if we were evicted). Nothing was committed: forget those
   * partitions, adopt the states in Postgres, and the next tick redoes the rest.
   */
  private async onFenced(e: FencedError, evaluated: number): Promise<void> {
    this.counts.fenced++;
    this.d.metrics.fencedWrites.inc();
    if (evaluated > 0) this.d.metrics.evaluations.labels('fenced').inc(evaluated);
    logger.warn(`[rule-engine] ${this.ownerId}: ${e.message}: dropping them`);
    // nothing of the tick was committed nor adopted in memory (Evaluator.commit was not called): the partitions still
    // owned are redone by the next tick as they are
    this.dropPartitions(e.partitions.filter((p) => this.assigned.has(p)), 'fenced');
  }

  /** Every RULE_FULL_RELOAD_MS: the safety net for a lost config.changed. */
  fullReload(): Promise<void> {
    return this.serial(async () => {
      const rows = await this.d.store.loadRules(this.tenants);
      const live = new Set(rows.filter((r) => r.rule).map((r) => r.rule_id));
      for (const id of this.evaluator.ruleIds()) {
        if (live.has(id)) continue;
        const r = this.evaluator.remove(id);
        if (r.transitions.length > 0) {
          const row = await this.d.store.loadRule(id); // disabled or deleted? (rare: a lost config.changed)
          if (!row || row.deleted) for (const t of r.transitions) t.ruleDeleted = true;
        }
        await this.applyChange(r.transitions, r.writes);
      }
      for (const row of rows) {
        if (!row.rule) continue;
        const r = this.evaluator.upsert(row.rule);
        await this.applyChange(r.transitions, r.writes);
      }
      this.d.metrics.reloads.labels('full').inc();
      this.d.metrics.rulesLoaded.set(this.evaluator.rulesLoaded);
    });
  }

  /** Redis alert:{tenant}:{rule_id}: an ephemeral copy for fast reads; Postgres stays authoritative. */
  private async mirror(writes: StateWrite[]): Promise<void> {
    const redis = this.d.redis;
    if (!redis || writes.length === 0) return;
    try {
      const p = redis.pipeline();
      for (const w of writes) {
        const s = w.state;
        p.hset(`alert:{${w.tenant_id}}:${w.rule_id}`, { state: s.state, alert_id: s.alertId ?? '', breach_streak: s.breachStreak, clear_streak: s.clearStreak, last_window_start: s.lastWindowStart ?? '', cooldown_until: s.cooldownUntil ?? '', seq: s.seq, rule_version: w.rule_version });
      }
      await p.exec();
    } catch {
      this.d.metrics.mirrorErrors.inc();
    }
  }

  /** Every loaded rule's state as committed in Postgres -> the mirror (at start, then every RULE_MIRROR_REFRESH_MS). */
  private async mirrorAll(): Promise<void> {
    if (!this.d.redis) return;
    const states = await this.d.store.loadStates(this.evaluator.ruleIds());
    const writes = [...states].filter(([id]) => this.evaluator.rule(id)).map(([id, state]) => ({ rule_id: id, tenant_id: this.evaluator.rule(id)!.tenant_id, rule_version: this.evaluator.rule(id)!.version, state, expected: null }));
    await this.mirror(writes);
    this.d.metrics.mirrorRefreshes.inc();
  }

  stats() {
    const now = this.now();
    return {
      host: hostname(),
      owner_id: this.ownerId,
      partition_count: this.partitionCount,
      assigned: [...this.assigned].sort((a, b) => a - b),
      generations: Object.fromEntries(this.generations),
      running: this.running,
      rules_ready: this.rulesReady,
      config_ready: this.configReady,
      rules_loaded: this.evaluator.rulesLoaded,
      open_windows: this.asm.openWindows,
      eval_watermark_ms: this.wm.value(now, this.assigned),
      partitions: this.wm.snapshot(now),
      positions: Object.fromEntries([...this.positions].map(([p, o]) => [p, String(o)])),
      saved_offsets: Object.fromEntries([...this.savedOffsets].map(([p, o]) => [p, String(o)])),
      counts: this.counts,
      last_error: this.lastError,
      rules: this.evaluator.snapshot(),
    };
  }

  async stop(): Promise<void> {
    this.running = false;
    for (const t of this.timers) clearInterval(t);
    await this.chain.catch(() => undefined);
    await Promise.all([this.consumer?.disconnect().catch(() => undefined), this.configConsumer?.disconnect().catch(() => undefined)]);
  }
}

/** Avro longs / timestamp-millis may decode as numbers or bigints depending on the writer: plain numbers here. */
function normalize(r: AggregateRecord): AggregateRecord {
  const n = (v: unknown) => (v === null || v === undefined ? null : Number(v));
  return {
    ...r,
    window_start: Number(r.window_start),
    window_end: Number(r.window_end),
    cnt: Number(r.cnt),
    value_cnt: Number(r.value_cnt),
    sum_value: Number(r.sum_value),
    min_value: n(r.min_value),
    max_value: n(r.max_value),
    version: Number(r.version),
    watermark_ms: n(r.watermark_ms),
  };
}
