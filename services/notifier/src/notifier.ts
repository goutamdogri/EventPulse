// S5-F8 (step 9b): the notifier. Consumes actions.pending (group notifier, manual commits: at least once) and delivers
// each action to its webhook endpoint:
//
//   1. action_log: delivered already -> skip (duplicate), commit. Else attempts + 1, status delivering.
//   2. the endpoint (CacheAside ep:{id}, invalidated by config.changed kind=endpoint); disabled / deleted / unknown
//      -> dlq (endpoint_disabled / endpoint_unknown)
//   3. POST (deliver.ts): Idempotency-Key = the action's key, X-EventPulse-Delivery = action id, X-EventPulse-Attempt
//   4. classify (classify.ts): success -> delivered; transient -> in-process retry (backoff, Retry-After), at most
//      NOTIFIER_INPROCESS_RETRIES, then failed; permanent -> failed (410: counts toward disabling the endpoint)
//      [crash: notifier:after-deliver-before-mark]
//   5. mark (action_log + actions), commit the offset                                [crash: after-mark-before-commit]
//
// A crash between the 2xx and the mark delivers again after restart: at-least-once delivery, ONE EFFECTIVE delivery
// per key (the receiver dedups by Idempotency-Key). Step 9c replaces the in-process retries with retry tiers + DLQ.
import type { CacheAside } from '@eventpulse/cache';
import type { FaultInjector } from '@eventpulse/fault-injector';
import { RdKafkaErrors, createKafka } from '@eventpulse/kafka-config';
import type { Consumer } from '@eventpulse/kafka-config';
import { HEADER_KIND } from '@eventpulse/outbox';
import type { ConfigChangedSerde } from '@eventpulse/outbox';
import type { RecordSerde } from '@eventpulse/schema';
import type { ActionRecord } from './body.js';
import { webhookBody, webhookHeaders } from './body.js';
import { classify, outcomeLabel } from './classify.js';
import type { NotifierConfig } from './config.js';
import type { Deliverer } from './deliver.js';
import type { NotifierMetrics } from './metrics.js';
import type { EndpointRow, NotifierStore } from './store.js';

export type HandleResult = 'delivered' | 'failed' | 'dlq' | 'duplicate';

type TopicPartition = { topic: string; partition: number; offset?: number };

export interface NotifierDeps {
  store: NotifierStore;
  metrics: NotifierMetrics;
  faults: FaultInjector;
  serde: RecordSerde<ActionRecord>;
  configSerde: ConfigChangedSerde | null;
  deliverer: Deliverer;
  endpoints: CacheAside<EndpointRow>;
  log: (s: string) => void;
  sleep?: (ms: number) => Promise<void>;
  random?: () => number;
}

export class Notifier {
  private consumer: Consumer | null = null;
  private configConsumer: Consumer | null = null;
  /** consecutive 410s per endpoint (reset by a 2xx) */
  private readonly gone = new Map<string, number>();
  private readonly sleep: (ms: number) => Promise<void>;
  private readonly random: () => number;
  running = false;
  configReady = false;
  readonly counts = { messages: 0, delivered: 0, failed: 0, dlq: 0, duplicates: 0, undecodable: 0, attempts: 0, disabled: 0 };

  constructor(
    readonly cfg: NotifierConfig,
    private readonly d: NotifierDeps,
  ) {
    this.sleep = d.sleep ?? ((ms) => new Promise((r) => setTimeout(r, ms)));
    this.random = d.random ?? Math.random;
  }

  /** One action, start to finish (tests call this directly). Throws only when Postgres is unavailable. */
  async handle(a: ActionRecord): Promise<HandleResult> {
    const m = this.d.metrics;
    let attempt = await this.d.store.beginAttempt(a);
    if (attempt === null) return this.finish('duplicate');
    const ep = await this.d.endpoints.get(a.endpoint_id);
    if (!ep || !ep.enabled || ep.deleted) {
      await this.d.store.markDlq(a, ep ? 'endpoint_disabled' : 'endpoint_unknown');
      return this.finish('dlq');
    }
    const label = m.endpoint(ep.endpoint_id);
    const body = webhookBody(a);
    for (let n = 1; ; n++) {
      m.inflight.labels(label).inc();
      let r;
      try {
        r = await this.d.deliverer.post(ep, body, webhookHeaders(a, attempt));
      } finally {
        m.inflight.labels(label).dec();
      }
      this.counts.attempts++;
      const o = classify(r);
      m.attempts.labels(label, outcomeLabel(o)).inc();
      m.duration.labels(label).observe(r.durationMs / 1000);
      if (o.kind === 'success') {
        this.d.faults.hit('notifier:after-deliver-before-mark');
        await this.d.store.markDelivered(a, r.status!);
        m.latency.observe(Math.max(0, Date.now() - a.created_at) / 1000);
        this.gone.delete(ep.endpoint_id);
        return this.finish('delivered');
      }
      if (o.kind === 'permanent') {
        await this.d.store.markFailed(a, r.status ?? null, o.reason);
        if (o.gone) await this.countGone(ep.endpoint_id);
        return this.finish('failed');
      }
      if (n > this.cfg.inProcessRetries) {
        await this.d.store.markFailed(a, r.status ?? null, `transient_exhausted:${o.reason}${r.errorMessage ? ` ${r.errorMessage}` : ''}`);
        return this.finish('failed');
      }
      const backoff = this.cfg.retryBackoffMs * 2 ** (n - 1) * (0.5 + this.random());
      await this.sleep(o.retryAfterMs !== undefined ? Math.min(o.retryAfterMs, this.cfg.retryAfterMaxMs) : backoff);
      const next = await this.d.store.beginAttempt(a);
      if (next === null) return this.finish('duplicate'); // delivered meanwhile by another consumer
      attempt = next;
    }
  }

  private finish(r: HandleResult): HandleResult {
    this.d.metrics.results.labels(r).inc();
    if (r === 'duplicate') {
      this.d.metrics.duplicates.inc();
      this.counts.duplicates++;
    } else this.counts[r]++;
    return r;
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

  async start(): Promise<void> {
    this.running = true;
    await this.startConfigConsumer();
    this.consumer = createKafka(this.cfg.kafka).consumer({
      kafkaJS: { groupId: this.cfg.groupId, fromBeginning: true, autoCommit: false, allowAutoTopicCreation: false },
    } as any);
    await this.consumer.connect();
    await this.consumer.subscribe({ topics: [this.cfg.topic] });
    await this.consumer.run({
      partitionsConsumedConcurrently: this.cfg.partitionsConcurrently,
      eachMessage: async ({ topic, partition, message }: any) => {
        this.counts.messages++;
        if (message.value) {
          let a: ActionRecord | null = null;
          try {
            await this.d.serde.prefetch([message.value]);
            a = normalize(this.d.serde.decode(message.value));
          } catch (e) {
            if ((e as Error).name === 'RegistryUnavailableError') throw e; // retried: nothing done
            this.counts.undecodable++;
            this.d.metrics.undecodable.inc();
            this.d.metrics.results.labels('undecodable').inc();
          }
          if (a) {
            await this.handle(a); // Postgres down: throws -> the message comes again
            this.d.faults.hit('notifier:after-mark-before-commit');
          }
        }
        await this.consumer!.commitOffsets([{ topic, partition, offset: String(BigInt(message.offset) + 1n) }]);
      },
    });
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
    return { running: this.running, config_ready: this.configReady, counts: this.counts, gone: Object.fromEntries(this.gone) };
  }

  async stop(): Promise<void> {
    this.running = false;
    await Promise.all([this.consumer?.disconnect().catch(() => undefined), this.configConsumer?.disconnect().catch(() => undefined)]);
    await this.d.deliverer.close();
  }
}

function normalize(a: ActionRecord): ActionRecord {
  const n = (v: unknown) => (v === null || v === undefined ? null : Number(v));
  return { ...a, rule_version: Number(a.rule_version), seq: Number(a.seq), window: { start: Number(a.window.start), end: Number(a.window.end) }, value: n(a.value), threshold: n(a.threshold), suppressed: Number(a.suppressed ?? 0), created_at: Number(a.created_at) };
}
