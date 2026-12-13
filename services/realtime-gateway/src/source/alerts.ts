// alerts.changed -> the alert store (plan step 7.2).
//
// Same reading model as the aggregates source (source/aggregates.ts): every instance reads every partition itself
// (manual assign, no group, nothing committed). The topic is compacted with key tenant|rule_id, so reading it from the
// beginning gives the current state of every rule: warm-up reads every partition from its low watermark up to the high
// watermark captured at start (or its end, partition.eof), then keeps reading live. Readiness (`alerts_warmup`) waits
// for it, so an `alerts` snapshot never misses a firing alert after a restart.
//
// A null value is a tombstone (the rule was deleted). A record that does not decode is counted and skipped.

import { randomUUID } from 'node:crypto';
import Confluent from '@confluentinc/kafka-javascript';
import type { KafkaClientConfig } from '@eventpulse/kafka-config';
import { RecordSerde, RegistryClient, SUBJECT_ALERTS_CHANGED, latestSchema } from '@eventpulse/schema';
import type { Logger } from '../log.js';
import type { GatewayMetrics } from '../metrics.js';
import type { AlertRecord, AlertStore } from '../state/alert-store.js';
import { parseAlertKey } from '../state/alert-store.js';

type Cb<T> = (err: unknown, v: T) => void;
const call = <T>(fn: (cb: Cb<T>) => void) => new Promise<T>((res, rej) => fn((err, v) => (err ? rej(err) : res(v))));

export interface AlertsSourceOptions {
  instance: string;
  topic: string;
  kafka: KafkaClientConfig;
  registry: { url: string; timeoutMs: number };
  batch?: number;
  isReserved: (tenant: string) => boolean;
}

interface PartitionState {
  position: number;
  startHigh: number;
  warm: boolean;
}

export class AlertsSource {
  private consumer: any;
  private readonly serde: RecordSerde<AlertRecord>;
  private readonly parts = new Map<number, PartitionState>();
  private running = false;
  private loop: Promise<void> | null = null;
  private warmStartedAt = 0;
  private warmedAt: number | null = null;
  private warmRecords = 0;
  private pendingEof: { partition: number; offset: number }[] = [];

  constructor(
    private readonly o: AlertsSourceOptions,
    private readonly store: AlertStore,
    private readonly metrics: GatewayMetrics,
    private readonly log: Logger,
  ) {
    this.serde = new RecordSerde<AlertRecord>(new RegistryClient(o.registry), { subject: SUBJECT_ALERTS_CHANGED, schema: latestSchema(SUBJECT_ALERTS_CHANGED).parsed });
  }

  get warmedUp(): boolean {
    return this.warmedAt !== null;
  }

  get warmedAtMs(): number | null {
    return this.warmedAt;
  }

  stats() {
    return {
      topic: this.o.topic,
      warmed_up: this.warmedUp,
      warmup_ms: this.warmedAt !== null ? this.warmedAt - this.warmStartedAt : null,
      warmup_records: this.warmRecords,
      alerts: this.store.size,
      tenants: this.store.tenantCount,
      partitions: Object.fromEntries([...this.parts].map(([p, s]) => [p, { position: s.position, start_high: s.startHigh, warm: s.warm }])),
    };
  }

  async start(): Promise<void> {
    this.warmStartedAt = Date.now();
    const k = this.o.kafka;
    this.consumer = new (Confluent as any).KafkaConsumer(
      {
        'bootstrap.servers': k.brokers.join(','),
        'client.id': `gw-${this.o.instance}-alerts`,
        // Required by librdkafka without a group; never joined, nothing stored for it.
        'group.id': `gw-${this.o.instance}-alerts-${randomUUID()}`,
        'enable.auto.commit': false,
        'enable.auto.offset.store': false,
        'enable.partition.eof': true,
        'socket.timeout.ms': k.requestTimeoutMs,
      },
      { 'auto.offset.reset': 'earliest' },
    );
    this.consumer.setDefaultIsTimeoutOnlyForFirstMessage(true);
    this.consumer.setDefaultConsumeTimeout(250);
    // partition.eof comes before the batch's messages reach the callback: applied after them (see aggregates.ts).
    this.consumer.on('partition.eof', (e: { partition: number; offset: number }) => this.pendingEof.push({ partition: e.partition, offset: Number(e.offset) }));
    await call((cb) => this.consumer.connect({ timeout: k.connectionTimeoutMs * 3 }, cb));
    const md: any = await call((cb) => this.consumer.getMetadata({ topic: this.o.topic, timeout: k.requestTimeoutMs }, cb));
    const t = md.topics.find((x: any) => x.name === this.o.topic);
    if (!t || t.partitions.length === 0) throw new Error(`topic ${this.o.topic} not found`);
    const partitions: number[] = t.partitions.map((p: any) => p.id as number).sort((a: number, b: number) => a - b);
    for (const p of partitions) {
      const w: any = await call((cb) => this.consumer.queryWatermarkOffsets(this.o.topic, p, k.requestTimeoutMs, cb));
      const low = Number(w.lowOffset);
      const high = Number(w.highOffset);
      this.parts.set(p, { position: low, startHigh: high, warm: low >= high });
    }
    this.consumer.assign([...this.parts].map(([partition, s]) => ({ topic: this.o.topic, partition, offset: s.position })));
    this.log.info('alerts source assigned', { topic: this.o.topic, partitions: partitions.length, to_replay: [...this.parts.values()].reduce((n, s) => n + Math.max(0, s.startHigh - s.position), 0) });
    this.checkWarm();
    this.running = true;
    this.loop = this.run();
  }

  async stop(): Promise<void> {
    this.running = false;
    await this.loop?.catch(() => undefined);
    if (this.consumer) await call((cb) => this.consumer.disconnect(cb)).catch(() => undefined);
  }

  private async run(): Promise<void> {
    const n = this.o.batch ?? 500;
    while (this.running) {
      let batch: any[];
      try {
        batch = await call((cb) => this.consumer.consume(n, cb));
      } catch (e) {
        this.log.warn('alerts consume failed', { error: (e as Error).message });
        await new Promise((r) => setTimeout(r, 500));
        continue;
      }
      const eofs = this.pendingEof;
      this.pendingEof = [];
      if (batch.length > 0) await this.handle(batch);
      for (const e of eofs) this.eof(e.partition, e.offset);
      if (batch.length === 0) continue;
      await new Promise((r) => setImmediate(r));
    }
  }

  private async handle(batch: any[]): Promise<void> {
    await this.serde.prefetch(batch.map((m) => m.value).filter((v) => v)).catch(() => undefined);
    for (const m of batch) {
      const st = this.parts.get(m.partition);
      if (st) st.position = Number(m.offset) + 1;
      this.metrics.recordsIn.labels(this.o.topic).inc();
      this.metrics.sourceBytesIn.labels(this.o.topic).inc((m.value?.length ?? 0) + (m.key?.length ?? 0));
      if (!this.warmedUp) this.warmRecords++;
      this.apply(m);
      if (st && !st.warm && st.position >= st.startHigh) {
        st.warm = true;
        this.checkWarm();
      }
    }
    for (const [state, n] of Object.entries(this.store.counts())) this.metrics.alertsHeld.labels(state).set(n);
  }

  private apply(m: { key?: Buffer | string | null; value: Buffer | null }): void {
    if (!m.value) {
      const k = m.key ? parseAlertKey(m.key.toString()) : null;
      if (!k) return void this.metrics.alertRecords.labels('decode_error').inc();
      this.metrics.alertRecords.labels(this.store.remove(k.tenant, k.ruleId)).inc();
      return;
    }
    let r: AlertRecord;
    try {
      r = this.serde.decode(m.value);
    } catch {
      return void this.metrics.alertRecords.labels('decode_error').inc();
    }
    if (this.o.isReserved(r.tenant_id)) return;
    this.metrics.alertRecords.labels(this.store.apply(r)).inc();
  }

  private eof(partition: number, offset: number): void {
    const st = this.parts.get(partition);
    if (!st) return;
    if (offset > st.position) st.position = offset;
    if (!st.warm) {
      st.warm = true;
      this.checkWarm();
    }
  }

  private checkWarm(): void {
    if (this.warmedAt !== null) return;
    for (const s of this.parts.values()) if (!s.warm) return;
    this.warmedAt = Date.now();
    this.log.info('alerts warm-up complete', { seconds: (this.warmedAt - this.warmStartedAt) / 1000, records: this.warmRecords, alerts: this.store.size, tenants: this.store.tenantCount });
  }
}
