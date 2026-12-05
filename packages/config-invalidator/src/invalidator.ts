// ConfigInvalidator (S5-F5, step 2b): this node's consumer of config.changed.
//
//   admin write --tx--> outbox --relay--> config.changed --(every node, its OWN group)--> ConfigInvalidator
//                                                                                         cfg:{tenant}   L1 + L2 DEL + ver:
//                                                                                         key:{hash}     (api_key)
//                                                                                         ep:{endpoint}  (endpoint, notifier)
//
// Every node needs every message, because every node has its own L1: group `cfg-inval-<service>-<host>-<pid>`, start
// at "latest", never commit (a new process starts empty anyway, and dead groups without offsets disappear). L2 is
// deleted by every node; N deletes of one key are harmless.
//
//   kind tenant_config | limits   -> cfg.invalidate(tenant, version)
//   kind endpoint                 -> cfg (endpoint ids are part of the snapshot) + endpoint.invalidate(id, version)
//   kind api_key                  -> key.invalidate(key_hash, version)
//   kind rule                     -> ignored here (the rule engine has its own consumer)
//   undecodable (registry down)   -> the Kafka key is the tenant and the headers carry kind + version: cfg is still
//                                    invalidated exactly; key / endpoint caches drop their whole L1 (entity id unknown)
//
// The version passed to invalidate() is the event's (tenants.config_version): no load of an older snapshot can be
// cached afterwards, on any node (packages/cache, version guard).
import { hostname } from 'node:os';
import { RdKafkaErrors, configInvalidationGroup, createKafka } from '@eventpulse/kafka-config';
import type { Consumer, KafkaClientConfig } from '@eventpulse/kafka-config';
import { HEADER_KIND, HEADER_VERSION, isDirectoryKind } from '@eventpulse/outbox';
import type { DirectoryKind } from '@eventpulse/outbox';
import type { DecodedConfigChanged } from '@eventpulse/outbox';
import { GapTracker } from './gap.js';
import type { InvalidationMetrics } from './metrics.js';

/** What the invalidator needs from a cache (CacheAside fits). */
export interface Invalidatable {
  invalidate(key: string, minVersion?: number | null, source?: 'event' | 'manual'): Promise<void>;
  clearL1(): void;
}

export interface InvalidationTargets {
  cfg?: Invalidatable;
  key?: Invalidatable;
  endpoint?: Invalidatable;
}

export interface ConfigInvalidatorOptions {
  kafka: KafkaClientConfig;
  topic: string;
  /** Service name in the group id (ingest-api, query-api, notifier). */
  service: string;
  groupId?: string;
  serde: { decode(b: Buffer): Promise<DecodedConfigChanged> };
  targets: InvalidationTargets;
  /** Flush L1 when the consumer was not caught up for longer than this (CFG_INVAL_MAX_GAP_MS, default 30 s). */
  maxGapMs: number;
  /** How often to check that the consumer is caught up (CFG_INVAL_PROBE_MS, default 1 s). */
  probeIntervalMs: number;
  metrics?: InvalidationMetrics;
  log?: (line: string) => void;
  now?: () => number;
  /**
   * S6-F5 (step 5b): a directory event (kind shard_map | ring, epoch = the shard map epoch; for ring also the ring id).
   * The shard router and the Redis ring followers refresh on it; nothing is invalidated.
   */
  onDirectory?: (kind: DirectoryKind, epoch: number | null, ringId: string | null) => void | Promise<void>;
  /**
   * stop() waits at most this long for the consumer to leave its group (default 250 ms). The group commits nothing
   * and is never reused, so abandoning it is harmless (the broker drops the member after its session timeout); an
   * unbounded wait (~1 s) would delay every node's shutdown drain.
   */
  stopTimeoutMs?: number;
}

export type HandleOutcome = 'applied' | 'ignored' | 'fallback';

export interface RawConfigMessage {
  partition?: number;
  offset?: string;
  key: Buffer | string | null;
  value: Buffer | null;
  headers?: Record<string, unknown>;
}

const header = (h: Record<string, unknown> | undefined, k: string): string | undefined => {
  const v = h?.[k];
  const one = Array.isArray(v) ? v[0] : v;
  return one === undefined || one === null ? undefined : Buffer.isBuffer(one) ? one.toString('utf8') : String(one);
};

export class ConfigInvalidator {
  readonly groupId: string;
  private consumer?: Consumer;
  private admin?: ReturnType<ReturnType<typeof createKafka>['admin']>;
  private timer?: NodeJS.Timeout;
  private running = false;
  private probing = false;
  private readonly now: () => number;
  private readonly gap: GapTracker;
  private caughtUp = false;
  readonly counts: Record<string, number> = {};

  constructor(private readonly o: ConfigInvalidatorOptions) {
    this.groupId = o.groupId ?? configInvalidationGroup(o.service, hostname(), process.pid);
    this.now = o.now ?? Date.now;
    this.gap = new GapTracker(o.maxGapMs, this.now());
  }

  /** One message -> invalidations. Never throws (cache invalidation swallows L2 errors; decode errors fall back). */
  async handle(m: RawConfigMessage): Promise<HandleOutcome> {
    const t = this.o.targets;
    let e: DecodedConfigChanged;
    try {
      if (!m.value) throw new Error('empty value');
      e = await this.o.serde.decode(m.value);
    } catch (err) {
      const kind = header(m.headers, HEADER_KIND) ?? 'tenant_config';
      const version = Number(header(m.headers, HEADER_VERSION));
      if (isDirectoryKind(kind)) {
        await this.directory(kind, Number.isFinite(version) ? version : null, null);
        return this.outcome(kind, 'fallback');
      }
      const tenant = m.key === null ? null : Buffer.isBuffer(m.key) ? m.key.toString('utf8') : m.key;
      if (tenant && kind !== 'rule' && kind !== 'api_key') await t.cfg?.invalidate(tenant, Number.isFinite(version) ? version : null);
      if (kind === 'endpoint') t.endpoint?.clearL1();
      if (kind === 'api_key') t.key?.clearL1();
      this.o.log?.(`[config-invalidator] undecodable config.changed (${(err as Error).message}); fell back to key ${tenant} kind ${kind}`);
      return this.outcome(kind, 'fallback');
    }
    this.o.metrics?.lag.labels(e.kind).observe(Math.max(0, this.now() - e.changedAt.getTime()) / 1000);
    if (isDirectoryKind(e.kind)) {
      await this.directory(e.kind, e.version, e.kind === 'ring' ? e.entityId : null);
      return this.outcome(e.kind, 'applied');
    }
    switch (e.kind) {
      case 'tenant_config':
      case 'limits':
        await t.cfg?.invalidate(e.tenantId, e.version);
        return this.outcome(e.kind, 'applied');
      case 'endpoint':
        await t.cfg?.invalidate(e.tenantId, e.version);
        if (e.entityId) await t.endpoint?.invalidate(e.entityId, e.version);
        return this.outcome(e.kind, 'applied');
      case 'api_key':
        if (e.entityId) await t.key?.invalidate(e.entityId, e.version);
        else t.key?.clearL1();
        return this.outcome(e.kind, 'applied');
      default:
        return this.outcome(e.kind, 'ignored');
    }
  }

  private async directory(kind: DirectoryKind, epoch: number | null, ringId: string | null): Promise<void> {
    try {
      await this.o.onDirectory?.(kind, epoch, ringId);
    } catch (e) {
      this.o.log?.(`[config-invalidator] directory event ${kind} epoch ${epoch} not applied: ${(e as Error).message} (the poll catches up)`);
    }
  }

  async start(): Promise<void> {
    const kafka = createKafka(this.o.kafka);
    this.admin = kafka.admin();
    await this.admin.connect();
    this.gap.start(await this.admin.fetchTopicOffsets(this.o.topic));
    this.flushAll('ready-start'); // whatever this process cached before it listened
    // Pin every assigned partition to the position the gap tracker holds (the end offsets read just above, then the
    // next offset after each consumed message). Without it "latest" is resolved lazily at the first fetch, and a
    // config.changed produced in between was skipped while the tracker still reported the node caught up: the e2e
    // lost the first change after start now and then (found at the Stage 5 close-out). Same fix as the notifier's.
    this.consumer = kafka.consumer({
      kafkaJS: { groupId: this.groupId, fromBeginning: false, autoCommit: false, allowAutoTopicCreation: false },
      rebalance_cb: (err: { code: number }, assignment: { topic: string; partition: number; offset?: number }[]) => {
        if (err.code !== RdKafkaErrors.ERR__ASSIGN_PARTITIONS) return undefined;
        return pinAssignment(assignment, this.gap.positionsSnapshot());
      },
    } as any);
    await this.consumer.connect();
    await this.consumer.subscribe({ topics: [this.o.topic] });
    await this.consumer.run({
      eachMessage: async ({ partition, message }) => {
        await this.handle({ partition, offset: message.offset, key: message.key ?? null, value: message.value ?? null, headers: message.headers as Record<string, unknown> | undefined });
        this.gap.consumed(partition, message.offset);
      },
    });
    this.running = true;
    this.timer = setInterval(() => void this.probe(), this.o.probeIntervalMs);
    this.timer.unref?.();
    this.o.log?.(`[config-invalidator] ${this.groupId} on ${this.o.topic} (from latest, max gap ${this.o.maxGapMs} ms)`);
  }

  async stop(): Promise<void> {
    this.running = false;
    clearInterval(this.timer);
    const done = Promise.all([this.consumer?.disconnect().catch(() => undefined), this.admin?.disconnect().catch(() => undefined)]);
    let t: NodeJS.Timeout | undefined;
    const cap = new Promise<void>((r) => {
      t = setTimeout(r, this.o.stopTimeoutMs ?? 250);
      t.unref?.();
    });
    await Promise.race([done, cap]);
    clearTimeout(t);
  }

  /** One liveness probe (also called by tests). */
  async probe(): Promise<void> {
    if (this.probing || !this.consumer || !this.admin) return;
    this.probing = true;
    try {
      let ok = false;
      try {
        const highs = await this.admin.fetchTopicOffsets(this.o.topic);
        ok = this.gap.isCaughtUp(this.consumer.assignment().length > 0, highs);
      } catch {
        ok = false;
      }
      this.caughtUp = ok;
      const before = this.gap.lastCaughtUpAt;
      const d = this.gap.probe(ok, this.now());
      if (d === 'ready') this.flushAll('ready');
      if (d === 'gap') {
        this.o.log?.(`[config-invalidator] not caught up for ${this.now() - before} ms (> ${this.o.maxGapMs}): L1 flushed`);
        this.flushAll('gap');
      }
      this.o.metrics?.caughtUp.set(ok ? 1 : 0);
      this.o.metrics?.lastCaughtUpAge.set(Math.max(0, this.now() - this.gap.lastCaughtUpAt) / 1000);
    } finally {
      this.probing = false;
    }
  }

  status() {
    return {
      groupId: this.groupId,
      topic: this.o.topic,
      running: this.running,
      ready: this.gap.isReady,
      caughtUp: this.caughtUp,
      lastCaughtUpAgeMs: Math.max(0, this.now() - this.gap.lastCaughtUpAt),
      positions: this.gap.positionsSnapshot(),
      counts: { ...this.counts },
    };
  }

  private flushAll(reason: 'ready-start' | 'ready' | 'gap') {
    const t = this.o.targets;
    t.cfg?.clearL1();
    t.key?.clearL1();
    t.endpoint?.clearL1();
    this.counts[`flush_${reason}`] = (this.counts[`flush_${reason}`] ?? 0) + 1;
    this.o.metrics?.flushes.labels(reason === 'ready-start' ? 'ready' : reason).inc();
  }

  private outcome(kind: string, outcome: HandleOutcome): HandleOutcome {
    this.counts[`${kind}_${outcome}`] = (this.counts[`${kind}_${outcome}`] ?? 0) + 1;
    this.o.metrics?.events.labels(kind, outcome).inc();
    return outcome;
  }
}

/** The assignment with each partition's offset set to the tracked position (partitions the tracker does not know: unchanged, "latest"). */
export function pinAssignment<T extends { partition: number; offset?: number }>(assignment: T[], positions: Record<number, string>): T[] {
  return assignment.map((tp) => (positions[tp.partition] !== undefined ? { ...tp, offset: Number(positions[tp.partition]) } : tp));
}
