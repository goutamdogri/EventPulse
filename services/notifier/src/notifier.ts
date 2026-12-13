// S5-F8: the notifier. Consumes actions.pending (group notifier) and its retry tiers actions.retry.1..N (one group
// per tier), delivers each action to its webhook endpoint, and routes failures (step 9c):
//
//   message ── delivered already (action_log)? ──────────────────────────────────────► skip (duplicate)
//          ── older than ACTION_MAX_AGE_MS? ─────────────────────────────────────────► DLQ expired
//          ── endpoint disabled / deleted / unknown? ───────────────────────────────► DLQ endpoint_*
//          ── endpoint cap / tenant cap full, or the endpoint's breaker open? ─────► tier 1, not_before, NO attempt
//          ── POST (9b: Idempotency-Key, timeouts, response cap) ─► classify
//               2xx        delivered (action_log + actions)        [crash: notifier:after-deliver-before-mark]
//               transient  next retry tier (not_before = jittered delay, raised by Retry-After), after tier N: DLQ
//               permanent  DLQ (410: counts toward disabling the endpoint)
//          ── mark ─► commit, IN ORDER per partition                [crash: notifier:after-mark-before-commit]
//
// Consumption never blocks a partition on a full cap: actions of one partition run concurrently (up to the global
// NOTIFIER_WORKERS pool, which the consumer DOES wait for), an action over a cap is deferred, and offsets are
// committed only up to the first action not finished yet (CommitTracker). At-least-once delivery, one effective
// delivery per Idempotency-Key.
import { CircuitBreaker, validTimestamp } from '@eventpulse/retry';
import type { BreakerState, ErrorClass, Origin } from '@eventpulse/retry';
import type { CacheAside } from '@eventpulse/cache';
import type { FaultInjector } from '@eventpulse/fault-injector';
import { RdKafkaErrors, createKafka } from '@eventpulse/kafka-config';
import type { Consumer } from '@eventpulse/kafka-config';
import { HEADER_KIND } from '@eventpulse/outbox';
import type { ConfigChangedSerde } from '@eventpulse/outbox';
import type { DlqRecorder, DlqSink } from '@eventpulse/sink-common';
import type { ActionRecord } from './body.js';
import { webhookBody, webhookHeaders } from './body.js';
import { signatureHeaders, signingSecrets } from '@eventpulse/webhook-signing';
import { logBlock } from '@eventpulse/ssrf-guard';
import { KeyedSemaphore, WorkerPool } from './caps.js';
import { classify, outcomeLabel } from './classify.js';
import { CommitTracker } from './commit-tracker.js';
import type { NotifierConfig } from './config.js';
import type { Deliverer } from './deliver.js';
import type { NotifierMetrics } from './metrics.js';
import { afterFailure, expired, readTierState, tierHeaders } from './router.js';
import type { TierState } from './router.js';
import type { EndpointRow, NotifierStore } from './store.js';

export type Result = 'delivered' | 'retry' | 'dlq' | 'deferred' | 'duplicate' | 'undecodable';

/** One consumed record: what is needed to decode it, re-publish it to a tier and dead-letter it. */
export interface Raw {
  topic: string;
  partition: number;
  offset: string;
  /** Kafka record timestamp (epoch ms string). S6-F1: carried as the origin's, dlq_meta's partition key. */
  timestamp?: string;
  key: Buffer | null;
  value: Buffer | null;
  headers: Record<string, unknown>;
}

type TopicPartition = { topic: string; partition: number; offset?: number };

export interface NotifierDeps {
  store: NotifierStore;
  metrics: NotifierMetrics;
  faults: FaultInjector;
  /** actions.pending-value (RecordSerde); tests pass a JSON stand-in */
  serde: { prefetch(values: (Buffer | null)[]): Promise<void>; decode(b: Buffer): ActionRecord };
  configSerde: ConfigChangedSerde | null;
  deliverer: Deliverer;
  endpoints: CacheAside<EndpointRow>;
  /** produce one record to a retry tier (acks=all) */
  tiers: { send(topic: string, m: { key: Buffer | null; value: Buffer | null; headers: Record<string, string | Buffer> }): Promise<void> };
  dlq: { sink: DlqSink; recorder: DlqRecorder };
  log: (s: string) => void;
  now?: () => number;
  random?: () => number;
  /** S6-F5 (step 5c): config.changed kind=shard_map: the shard router refreshes. */
  onShardMapChanged?: (epoch: number | null) => void;
}

class SeekBack extends Error {
  readonly name = 'SeekBack';
}

export class Notifier {
  private readonly consumers: Consumer[] = [];
  private configConsumer: Consumer | null = null;
  /** consecutive 410s per endpoint (reset by a 2xx) */
  private readonly gone = new Map<string, number>();
  private readonly breakers = new Map<string, { b: CircuitBreaker; tenant: string }>();
  private readonly endpointSem = new KeyedSemaphore();
  private readonly tenantSem = new KeyedSemaphore();
  private readonly tenantCaps = new Map<string, { max: number; at: number }>();
  readonly pool: WorkerPool;
  readonly tracker = new CommitTracker();
  private readonly inflight = new Set<Promise<void>>();
  /** idempotency keys being processed in this process: a second copy of one waits (deferred), never runs alongside */
  private readonly inflightKeys = new Set<string>();
  /** tier records held in memory until due (no head-of-line blocking), with their timers */
  private readonly delayed = new Set<NodeJS.Timeout>();
  private readonly now: () => number;
  private readonly random: () => number;
  private timers: NodeJS.Timeout[] = [];
  running = false;
  configReady = false;
  readonly counts: Record<Result | 'messages' | 'attempts' | 'disabled', number> = { messages: 0, attempts: 0, delivered: 0, retry: 0, dlq: 0, deferred: 0, duplicate: 0, undecodable: 0, disabled: 0 };

  constructor(
    readonly cfg: NotifierConfig,
    private readonly d: NotifierDeps,
  ) {
    this.now = d.now ?? Date.now;
    this.random = d.random ?? Math.random;
    this.pool = new WorkerPool(cfg.workers);
  }

  // ---------------------------------------------------------------------------------------------- one action

  /** One record of actions.pending (tier 0) or actions.retry.<tier>. Throws only when Postgres / Kafka fail. */
  async process(raw: Raw, tier: number): Promise<Result> {
    const now = this.now();
    let a: ActionRecord;
    try {
      if (!raw.value) throw new Error('empty value');
      await this.d.serde.prefetch([raw.value]);
      a = normalize(this.d.serde.decode(raw.value));
    } catch (e) {
      if ((e as Error).name === 'RegistryUnavailableError') throw e; // nothing done: retried
      await this.deadLetter(null, raw, readState(raw, tier), 'PERMANENT_PARSE', 'undecodable', (e as Error).message, null);
      return this.finish('undecodable');
    }
    const st = readState(raw, tier);
    // Actions of a partition run concurrently: two copies of one key must not both pass the delivered check.
    if (this.inflightKeys.has(a.idempotency_key)) return this.defer(raw, st, 'in_flight', now + this.deferDelay(st));
    this.inflightKeys.add(a.idempotency_key);
    try {
      return await this.deliverOne(a, raw, st, now);
    } finally {
      this.inflightKeys.delete(a.idempotency_key);
    }
  }

  private async deliverOne(a: ActionRecord, raw: Raw, st: TierState, now: number): Promise<Result> {
    // A deferral (breaker, caps) must cost no database work: a stuck tenant's backlog wakes up again and again, and
    // its queries would compete with every other tenant's deliveries (seen in the bulkhead test). So the delivered
    // check runs only where it decides something (before a dead letter); beginAttempt() dedups the rest.
    const dead = async (code: string, message: string) => ((await this.d.store.isDelivered(a)) ? this.finish('duplicate') : this.deadLetter(a, raw, st, 'PERMANENT_DELIVERY', code, message, null));
    if (expired(a.created_at, this.cfg.maxAgeMs, now)) return dead('expired', `older than ACTION_MAX_AGE_MS=${this.cfg.maxAgeMs}`);
    this.d.store.hint(a.endpoint_id, a.tenant_id); // S6-F5: the endpoint's shard is its tenant's
    const ep = await this.d.endpoints.get(a.endpoint_id);
    if (!ep || !ep.enabled || ep.deleted) return dead(ep ? 'endpoint_disabled' : 'endpoint_unknown', '');
    if (ep.secret === null) return dead('secret_unreadable', 'the endpoint secret does not decrypt with WEBHOOK_SECRET_KEY');

    // The breaker first: an open one defers to its half-open time, without touching the caps.
    const br = this.breaker(ep);
    if (!br.tryAcquire()) return this.defer(raw, st, 'breaker', br.halfOpenAt ?? now + this.deferDelay(st));
    // Bulkheads: never wait for a cap; a full one defers the action (not an attempt, and a probe slot is handed back).
    if (!this.endpointSem.tryAcquire(ep.endpoint_id, ep.max_concurrency)) {
      br.cancelProbe();
      return this.defer(raw, st, 'endpoint_cap', now + this.deferDelay(st));
    }
    const tenantMax = await this.tenantCap(a.tenant_id);
    if (!this.tenantSem.tryAcquire(a.tenant_id, tenantMax)) {
      this.endpointSem.release(ep.endpoint_id);
      br.cancelProbe();
      return this.defer(raw, st, 'tenant_cap', now + this.deferDelay(st));
    }
    try {
      const attempt = await this.d.store.beginAttempt(a);
      if (attempt === null) {
        br.cancelProbe();
        return this.finish('duplicate');
      }
      return await this.attempt(a, ep, br, attempt, raw, st);
    } finally {
      this.endpointSem.release(ep.endpoint_id);
      this.tenantSem.release(a.tenant_id);
    }
  }

  private async attempt(a: ActionRecord, ep: EndpointRow, br: CircuitBreaker, attempt: number, raw: Raw, st: TierState): Promise<Result> {
    const m = this.d.metrics;
    const label = m.endpoint(ep.endpoint_id);
    // the notification-delivery SLI: when the FIRST attempt of an action starts (retries are not observed again)
    if (attempt === 1) m.firstAttemptDelay.observe(Math.max(0, this.now() - a.created_at) / 1000);
    m.inflight.labels(label).inc();
    let r;
    try {
      // S5-F9: serialized once; these exact bytes are signed and sent (with one v1= per secret during a rotation)
      const body = Buffer.from(webhookBody(a), 'utf8');
      const s = signingSecrets(ep.secret!, ep.secretNext, ep.overlapUntilMs, this.now());
      if (s.promote) this.promote(ep.endpoint_id);
      // the timestamp is wall-clock time: receivers check it against their own clock (the injected clock is for routing)
      r = await this.d.deliverer.post(ep, body, { ...webhookHeaders(a, attempt), ...signatureHeaders(s.secrets, body, Date.now()) });
    } finally {
      m.inflight.labels(label).dec();
    }
    this.counts.attempts++;
    const o = classify(r);
    m.attempts.labels(label, outcomeLabel(o)).inc();
    m.duration.labels(label).observe(r.durationMs / 1000);
    if (o.kind === 'success') {
      br.onSuccess();
      this.d.faults.hit('notifier:after-deliver-before-mark');
      await this.d.store.markDelivered(a, r.status!);
      m.latency.observe(Math.max(0, this.now() - a.created_at) / 1000);
      this.gone.delete(ep.endpoint_id);
      return this.finish('delivered');
    }
    const message = r.errorMessage ?? (r.status !== undefined ? `HTTP ${r.status}` : '');
    if (r.ssrf) {
      // S5-F9: refused before (or instead of) talking to the endpoint: says nothing about its health
      br.cancelProbe();
      const e = { tenantId: a.tenant_id, endpointId: ep.endpoint_id, stage: r.ssrf.stage, url: r.ssrf.url, resolvedIps: r.ssrf.ips, reason: r.ssrf.reason, message };
      m.ssrfBlocked.labels(r.ssrf.stage, r.ssrf.reason).inc();
      logBlock('notifier', e);
      await this.d.store.audit(e);
      return this.deadLetter(a, raw, st, 'PERMANENT_DELIVERY', 'ssrf_blocked', `${r.ssrf.stage}: ${r.ssrf.reason}: ${message}`, null);
    }
    if (o.kind === 'permanent') {
      br.onSuccess(); // the endpoint answered: it is up, the request is what it refuses
      if (o.gone) await this.countGone(ep.endpoint_id);
      return this.deadLetter(a, raw, st, 'PERMANENT_DELIVERY', o.reason, message, r.status ?? null);
    }
    br.onFailure();
    const capped = o.retryAfterMs !== undefined ? { ...o, retryAfterMs: Math.min(o.retryAfterMs, this.cfg.retryAfterMaxMs) } : o;
    const next = afterFailure(capped, st.tierAttempts, this.cfg.tiers, this.now(), message, this.random);
    if (next.kind === 'dlq') return this.deadLetter(a, raw, st, next.errorClass, next.code, message, r.status ?? null);
    await this.d.tiers.send(next.topic, { key: raw.key, value: raw.value, headers: tierHeaders(raw.headers, next, originOf(raw, st, this.now()), { code: o.reason, message }, null) });
    await this.d.store.markRetrying(a, r.status ?? null, `${o.reason}${message ? `: ${message}` : ''}`);
    m.retries.labels(String(next.tier)).inc();
    return this.finish('retry');
  }

  private readonly promoted = new Set<string>();

  /** S5-F9: fold a finished rotation into the row, once per endpoint per process (the signing already ignores the old secret). */
  private promote(endpointId: string): void {
    if (this.promoted.has(endpointId)) return;
    this.promoted.add(endpointId);
    this.d.store.promoteSecret(endpointId).catch((e) => {
      this.promoted.delete(endpointId);
      this.d.log(`promoteSecret ${endpointId}: ${(e as Error).message}`);
    });
  }

  /** CAP_DEFER_MS doubled per deferral of this record, up to 30 s, jittered (0.5..1x): a stuck backlog churns less. */
  private deferDelay(st: TierState): number {
    return Math.round(Math.min(30_000, this.cfg.capDeferMs * 2 ** Math.min(st.deferrals, 10)) * (0.5 + this.random() / 2));
  }

  /** Back to tier 1, due at notBefore, WITHOUT using an attempt (breaker open, cap full). */
  private async defer(raw: Raw, st: TierState, reason: 'breaker' | 'endpoint_cap' | 'tenant_cap' | 'in_flight', notBefore: number): Promise<Result> {
    const topic = this.cfg.tiers.topics[0];
    await this.d.tiers.send(topic, { key: raw.key, value: raw.value, headers: tierHeaders(raw.headers, { notBefore, tierAttempts: st.tierAttempts }, originOf(raw, st, this.now()), null, { reason, count: st.deferrals + 1 }) });
    this.d.metrics.deferred.labels(reason).inc();
    return this.finish('deferred');
  }

  private async deadLetter(a: ActionRecord | null, raw: Raw, st: TierState, cls: ErrorClass, code: string, message: string, status: number | null): Promise<Result> {
    const published = await this.d.dlq.sink.publish([
      { raw: { partition: raw.partition, offset: raw.offset, timestamp: raw.timestamp, key: raw.key, value: raw.value, headers: raw.headers } as any, errorClass: cls, errorCode: code, errorMessage: message, attempts: st.tierAttempts, origin: originOf(raw, st, this.now()), failedTopic: raw.topic, tenantId: a?.tenant_id },
    ]);
    await this.d.dlq.recorder.record(published);
    if (a) await this.d.store.markDlq(a, `${cls}:${code}`, status);
    this.d.metrics.dlq.labels(code).inc();
    return this.finish('dlq');
  }

  private finish(r: Result): Result {
    this.d.metrics.results.labels(r).inc();
    if (r === 'duplicate') this.d.metrics.duplicates.inc();
    this.counts[r]++;
    return r;
  }

  private breaker(ep: EndpointRow): CircuitBreaker {
    const cur = this.breakers.get(ep.endpoint_id);
    if (cur) return cur.b;
    const c = this.cfg.breaker;
    const label = this.d.metrics.endpoint(ep.endpoint_id);
    const gauge = { closed: 0, 'half-open': 1, open: 2 } as const;
    const slot: { b: CircuitBreaker; tenant: string } = { tenant: ep.tenant_id, b: null as unknown as CircuitBreaker };
    slot.b = new CircuitBreaker(c.failures, c.openMs, this.now, {
      maxCooldownMs: c.maxOpenMs,
      errorRate: c.errorRate > 0 ? { threshold: c.errorRate, windowMs: c.windowMs, minCalls: c.minCalls } : undefined,
      onStateChange: (to: BreakerState) => {
        this.d.metrics.breakerState.labels(label).set(gauge[to]);
        this.d.metrics.breakerTransitions.labels(to).inc();
        this.d.log(`[notifier] breaker ${ep.endpoint_id} -> ${to}`);
        const b = slot.b;
        void this.d.store
          .saveBreaker({ endpointId: ep.endpoint_id, tenantId: ep.tenant_id, instance: this.cfg.instance, state: to, failures: b?.consecutiveFailures ?? 0, cooldownMs: b?.currentCooldownMs ?? c.openMs, halfOpenAt: b?.halfOpenAt ?? null })
          .catch(() => undefined);
      },
    });
    this.d.metrics.breakerState.labels(label).set(0);
    this.breakers.set(ep.endpoint_id, slot);
    return slot.b;
  }

  /** tenant_limits.action_concurrency, cached TENANT_CAP_CACHE_MS. */
  private async tenantCap(tenant: string): Promise<number> {
    const c = this.tenantCaps.get(tenant);
    if (c && this.now() - c.at < this.cfg.tenantCapCacheMs) return c.max;
    let max = c?.max ?? this.cfg.tenantConcurrencyDefault;
    try {
      max = await this.d.store.actionConcurrency(tenant, this.cfg.tenantConcurrencyDefault);
    } catch {
      /* keep what we knew */
    }
    this.tenantCaps.set(tenant, { max, at: this.now() });
    return max;
  }

  /** ENDPOINT_GONE_DISABLE consecutive 410s: disable it (admin-style write + config.changed). */
  private async countGone(endpointId: string): Promise<void> {
    if (this.cfg.goneDisable <= 0) return;
    const n = (this.gone.get(endpointId) ?? 0) + 1;
    this.gone.set(endpointId, n);
    if (n < this.cfg.goneDisable) return;
    this.gone.delete(endpointId);
    if (await this.d.store.disableEndpoint(endpointId)) {
      this.counts.disabled++;
      this.d.metrics.disabled.inc();
      this.d.log(`[notifier] endpoint ${endpointId} disabled after ${this.cfg.goneDisable} consecutive 410s`);
    }
    await this.d.endpoints.invalidate(endpointId, null, 'manual');
  }

  // ---------------------------------------------------------------------------------------------- consumers

  async start(): Promise<void> {
    this.running = true;
    await this.startConfigConsumer();
    const sources = [{ topic: this.cfg.topic, group: this.cfg.groupId, tier: 0 }, ...this.cfg.tiers.topics.map((topic, i) => ({ topic, group: `${this.cfg.retryGroupPrefix}${i + 1}`, tier: i + 1 }))];
    for (const s of sources) await this.startConsumer(s.topic, s.group, s.tier);
    const refresh = async () => {
      const z = await this.d.store.dlqSizes(this.cfg.dlqTopic).catch(() => null);
      if (z) {
        this.d.metrics.dlqSize.set(z.size);
        this.d.metrics.dlqOldest.set(z.oldestAgeS);
      }
      this.d.metrics.workersBusy.set(this.pool.inUse);
    };
    void refresh();
    this.timers.push(setInterval(() => void refresh(), 10_000));
  }

  private async startConsumer(topic: string, group: string, tier: number): Promise<void> {
    const c = createKafka(this.cfg.kafka).consumer({
      kafkaJS: { groupId: group, fromBeginning: true, autoCommit: false, allowAutoTopicCreation: false, maxWaitTimeInMs: this.cfg.fetchMaxWaitMs },
    } as any);
    this.consumers.push(c);
    await c.connect();
    await c.subscribe({ topics: [topic] });
    await c.run({
      eachBatchAutoResolve: false,
      partitionsConsumedConcurrently: this.cfg.partitionsConcurrently,
      eachBatch: async (payload: any) => {
        const { batch } = payload;
        for (const msg of batch.messages) {
          if (!this.running) return;
          const due = tier > 0 ? readTierState(msg.headers).notBefore - this.now() : 0;
          // A tier record that is not due yet is HELD in memory (offset uncommitted until it is done) and the
          // consumer reads on: pausing the partition instead would block every record behind it (head-of-line),
          // e.g. other endpoints' retries behind one dead endpoint's breaker deferrals. Past NOTIFIER_MAX_DELAYED
          // held records it falls back to pausing (bounded memory).
          if (due > 0 && this.delayed.size >= this.cfg.maxDelayed) {
            this.pause(c, topic, batch.partition, due);
            throw new SeekBack(`partition ${batch.partition} of ${topic} not due for ${due} ms (${this.delayed.size} held)`);
          }
          const off = BigInt(msg.offset);
          if (!this.tracker.take(topic, batch.partition, off)) {
            payload.resolveOffset(msg.offset); // in flight or committed already: a re-delivery
            continue;
          }
          payload.resolveOffset(msg.offset);
          const raw: Raw = { topic, partition: batch.partition, offset: msg.offset, timestamp: msg.timestamp, key: msg.key ?? null, value: msg.value ?? null, headers: msg.headers ?? {} };
          if (due > 0) {
            const t = setTimeout(() => {
              this.delayed.delete(t);
              if (!this.running) return; // not done, not committed: read again after a restart
              void this.pool.acquire().then(() => this.launch(c, raw, tier, off));
            }, due);
            this.delayed.add(t);
            this.d.metrics.held.set(this.delayed.size);
            continue;
          }
          await this.pool.acquire();
          this.launch(c, raw, tier, off);
        }
        this.d.metrics.held.set(this.delayed.size);
        await payload.heartbeat();
      },
    });
  }

  /** Run one taken record (a worker is held): process, then release the worker and commit what is committable. */
  private launch(c: Consumer, raw: Raw, tier: number, off: bigint): void {
    this.d.metrics.workersBusy.set(this.pool.inUse);
    this.counts.messages++;
    const task = this.runTask(raw, tier).finally(() => {
      this.pool.release();
      this.d.metrics.workersBusy.set(this.pool.inUse);
      const next = this.tracker.done(raw.topic, raw.partition, off);
      if (next !== null) void Promise.resolve(c.commitOffsets([{ topic: raw.topic, partition: raw.partition, offset: String(next) }])).catch(() => undefined);
    });
    this.inflight.add(task);
    void task.finally(() => this.inflight.delete(task));
  }

  /** process() with retries on infrastructure errors (Postgres / Kafka down): the record is never skipped. */
  private async runTask(raw: Raw, tier: number): Promise<void> {
    for (let n = 1; ; n++) {
      try {
        const r = await this.process(raw, tier);
        if (r !== 'duplicate') this.d.faults.hit('notifier:after-mark-before-commit');
        return;
      } catch (e) {
        if (!this.running) return; // shutting down: not done, not committed: re-delivered after restart
        this.d.log(`[notifier] ${raw.topic}:${raw.partition}@${raw.offset} failed (${(e as Error).message}), retrying`);
        await new Promise((r) => setTimeout(r, Math.min(30_000, 500 * 2 ** Math.min(n, 6))));
      }
    }
  }

  private pause(c: Consumer, topic: string, partition: number, ms: number) {
    try {
      c.pause([{ topic, partitions: [partition] }]);
    } catch {
      return;
    }
    const t = setTimeout(() => {
      this.timers = this.timers.filter((x) => x !== t);
      if (!this.running) return;
      try {
        c.resume([{ topic, partitions: [partition] }]);
      } catch {
        /* revoked meanwhile */
      }
    }, Math.min(ms, 60_000));
    this.timers.push(t);
  }

  /** config.changed kind=endpoint -> invalidate ep:{id}. Starts at the end offsets read at assignment (no gap). */
  private async startConfigConsumer(): Promise<void> {
    this.configConsumer = createKafka(this.cfg.kafka).consumer({
      kafkaJS: { groupId: this.cfg.configGroupId, fromBeginning: false, autoCommit: true, allowAutoTopicCreation: false },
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
        return assignment.map((tp) => (ends.has(tp.partition) ? { ...tp, offset: ends.get(tp.partition) } : tp));
      },
    } as any);
    await this.configConsumer.connect();
    await this.configConsumer.subscribe({ topics: [this.cfg.configTopic] });
    await this.configConsumer.run({
      eachMessage: async ({ message }: any) => {
        const kind = message.headers?.[HEADER_KIND]?.toString();
        if (kind === 'shard_map') {
          // S6-F5 (step 5c): the shard map moved (header version = its epoch)
          const v = Number(message.headers?.version?.toString());
          return void this.d.onShardMapChanged?.(Number.isFinite(v) ? v : null);
        }
        if (kind !== 'endpoint' || !message.value || !this.d.configSerde) return;
        try {
          const e = await this.d.configSerde.decode(message.value);
          if (e.entityId) await this.d.endpoints.invalidate(e.entityId, e.entityVersion || null);
        } catch (x) {
          this.d.log(`[notifier] config.changed not applied: ${(x as Error).message}`);
        }
      },
    });
  }

  stats() {
    return {
      running: this.running,
      config_ready: this.configReady,
      counts: this.counts,
      workers_busy: this.pool.inUse,
      held: this.delayed.size,
      uncommitted: this.tracker.pending(),
      breakers: Object.fromEntries([...this.breakers].map(([id, s]) => [id, { state: s.b.state(), half_open_at: s.b.halfOpenAt, cooldown_ms: s.b.currentCooldownMs, failures: s.b.consecutiveFailures }])),
      gone: Object.fromEntries(this.gone),
    };
  }

  async stop(): Promise<void> {
    this.running = false;
    for (const t of this.timers) clearTimeout(t);
    for (const t of this.delayed) clearTimeout(t); // held records: uncommitted, read again after a restart
    this.delayed.clear();
    await Promise.race([Promise.allSettled([...this.inflight]), new Promise((r) => setTimeout(r, 10_000))]);
    await Promise.all([...this.consumers.map((c) => c.disconnect().catch(() => undefined)), this.configConsumer?.disconnect().catch(() => undefined)]);
    await this.d.deliverer.close();
  }
}

const readState = (raw: Raw, tier: number): TierState => (tier > 0 ? readTierState(raw.headers) : { tierAttempts: 0, notBefore: 0, origin: null, deferrals: 0 });

/** Where the record was FIRST consumed (kept across tiers), else here and now. */
function originOf(raw: Raw, st: TierState, now: number): Origin {
  const timestamp = validTimestamp(raw.timestamp);
  return st.origin ?? { topic: raw.topic, partition: raw.partition, offset: raw.offset, firstFailedAt: new Date(now).toISOString(), ...(timestamp ? { timestamp } : {}) };
}

function normalize(a: ActionRecord): ActionRecord {
  const n = (v: unknown) => (v === null || v === undefined ? null : Number(v));
  return { ...a, rule_version: Number(a.rule_version), seq: Number(a.seq), window: { start: Number(a.window.start), end: Number(a.window.end) }, value: n(a.value), threshold: n(a.threshold), suppressed: Number(a.suppressed ?? 0), created_at: Number(a.created_at) };
}
