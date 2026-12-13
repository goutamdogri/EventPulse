// aggregates.out -> the series store (plan steps 2.1 and 2.2).
//
// Fan-out by reading, not by a group: every gateway instance reads EVERY partition itself (manual assign, no group
// membership, nothing committed; client.id gw-<instance>). A browser may land on any instance, and each instance can
// then answer any tenant from its own state. Step 8 / ADR 0036 records the decision and its cost.
//
// Warm-up: on start, every partition is read from offsetsForTimes(now - GW_WARMUP_HORIZON_MS) up to the high
// watermark captured at start. Readiness stays false until every partition got there, so no client sees a half
// built snapshot. aggregates.out is compact,delete, so the replay is bounded by the distinct window keys inside the
// horizon. After warm-up the same consumer keeps reading live.
//
// A record that does not decode is counted and skipped (the gateway is a reader: the DLQ belongs to producers).
// Reserved tenants (__probe) never enter the tenant state; their records feed the pipeline status (step 6), as do the
// emitted_at / watermark of every record and this reader's own lag.
//
// Step 9: the same class reads the dev-only synthetic topic (GW_SYNTHETIC_TOPIC, tools/agg-flood) next to
// aggregates.out; `accept` keeps each reader to its tenants (synthetic-* there, everything else here), so synthetic
// and real data never meet in one tenant's state. A synthetic reader feeds no pipeline status.

import { randomUUID } from 'node:crypto';
import Confluent from '@confluentinc/kafka-javascript';
import type { KafkaClientConfig } from '@eventpulse/kafka-config';
import { RecordSerde, RegistryClient, SUBJECT_AGGREGATES_OUT, latestSchema } from '@eventpulse/schema';
import type { Logger } from '../log.js';
import type { GatewayMetrics } from '../metrics.js';
import type { PipelineStatus } from '../state/pipeline-status.js';
import type { AggregateIn, SeriesStore } from '../state/series-store.js';

type Cb<T> = (err: unknown, v: T) => void;
const call = <T>(fn: (cb: Cb<T>) => void) => new Promise<T>((res, rej) => fn((err, v) => (err ? rej(err) : res(v))));

export interface AggregatesSourceOptions {
  instance: string;
  topic: string;
  kafka: KafkaClientConfig;
  registry: { url: string; timeoutMs: number };
  horizonMs: number;
  /** Records per consume() call. */
  batch?: number;
  isReserved: (tenant: string) => boolean;
  pipeline?: PipelineStatus;
  /** Step 9: tenants this reader may apply (others are dropped, reason tenant_filter); all when absent. */
  accept?: (tenant: string) => boolean;
}

/** Tenants of the synthetic input (tools/agg-flood). */
export const SYNTHETIC_TENANT_PREFIX = 'synthetic-';
export const isSynthetic = (tenant: string) => tenant.startsWith(SYNTHETIC_TENANT_PREFIX);

interface PartitionState {
  /** Next offset to read (last consumed + 1). */
  position: number;
  /** High watermark at start: warm-up of this partition ends there. */
  startHigh: number;
  warm: boolean;
}

export class AggregatesSource {
  private consumer: any;
  private readonly serde: RecordSerde<AggregateIn>;
  private readonly parts = new Map<number, PartitionState>();
  private running = false;
  private loop: Promise<void> | null = null;
  private lagTimer?: NodeJS.Timeout;
  private warmStartedAt = 0;
  private warmedAt: number | null = null;
  private warmRecords = 0;
  /** partition.eof events of the current consume call, applied only after its messages (see run()). */
  private pendingEof: { partition: number; offset: number }[] = [];

  constructor(
    private readonly o: AggregatesSourceOptions,
    private readonly store: SeriesStore,
    private readonly metrics: GatewayMetrics,
    private readonly log: Logger,
  ) {
    this.serde = new RecordSerde<AggregateIn>(new RegistryClient(o.registry), { subject: SUBJECT_AGGREGATES_OUT, schema: latestSchema(SUBJECT_AGGREGATES_OUT).parsed });
  }

  /** Every partition reached its high watermark of the start. */
  get warmedUp(): boolean {
    return this.warmedAt !== null;
  }

  stats() {
    return {
      topic: this.o.topic,
      warmed_up: this.warmedUp,
      warmup_ms: this.warmedAt !== null ? this.warmedAt - this.warmStartedAt : null,
      warmup_records: this.warmRecords,
      partitions: Object.fromEntries([...this.parts].map(([p, s]) => [p, { position: s.position, start_high: s.startHigh, warm: s.warm }])),
    };
  }

  async start(): Promise<void> {
    this.warmStartedAt = Date.now();
    const k = this.o.kafka;
    this.consumer = new (Confluent as any).KafkaConsumer(
      {
        'bootstrap.servers': k.brokers.join(','),
        'client.id': `gw-${this.o.instance}`,
        // Required by librdkafka even without a group; never joined (no subscribe), so nothing is ever stored for it.
        'group.id': `gw-${this.o.instance}-${randomUUID()}`,
        'enable.auto.commit': false,
        'enable.auto.offset.store': false,
        'enable.partition.eof': true,
        'socket.timeout.ms': k.requestTimeoutMs,
      },
      { 'auto.offset.reset': 'earliest' },
    );
    // The client emits partition.eof synchronously while walking a batch, BEFORE the consume callback gets the
    // batch's messages. Handling it right away would mark a partition warm (readiness true) while its last records are
    // still unapplied: a client could get a partial snapshot. Queue it; run() applies it after the batch.
    // consume(n) would otherwise wait up to its timeout (1 s by default) for n records: at a moderate input rate live
    // changes would reach clients in bursts, up to a second late (found by the step 3 throttle test). Wait only for
    // the first record, then take what is there.
    this.consumer.setDefaultIsTimeoutOnlyForFirstMessage(true);
    this.consumer.setDefaultConsumeTimeout(250);
    this.consumer.on('partition.eof', (e: { partition: number; offset: number }) => this.pendingEof.push({ partition: e.partition, offset: Number(e.offset) }));
    await call((cb) => this.consumer.connect({ timeout: k.connectionTimeoutMs * 3 }, cb));
    const md: any = await call((cb) => this.consumer.getMetadata({ topic: this.o.topic, timeout: k.requestTimeoutMs }, cb));
    const t = md.topics.find((x: any) => x.name === this.o.topic);
    if (!t || t.partitions.length === 0) throw new Error(`topic ${this.o.topic} not found`);
    const partitions: number[] = t.partitions.map((p: any) => p.id as number).sort((a: number, b: number) => a - b);

    const since = Date.now() - this.o.horizonMs;
    const found: { partition: number; offset: number }[] = await call((cb) =>
      this.consumer.offsetsForTimes(partitions.map((partition) => ({ topic: this.o.topic, partition, offset: since })), k.requestTimeoutMs, cb),
    );
    for (const p of partitions) {
      const w: any = await call((cb) => this.consumer.queryWatermarkOffsets(this.o.topic, p, k.requestTimeoutMs, cb));
      const high = Number(w.highOffset);
      const at = found.find((f) => f.partition === p);
      // -1: no record at or after the time -> nothing to replay on this partition.
      let from = at && Number(at.offset) >= 0 ? Number(at.offset) : high;
      from = Math.max(from, Number(w.lowOffset));
      this.parts.set(p, { position: from, startHigh: high, warm: from >= high });
    }
    this.consumer.assign([...this.parts].map(([partition, s]) => ({ topic: this.o.topic, partition, offset: s.position })));
    this.log.info('aggregates source assigned', {
      topic: this.o.topic,
      partitions: partitions.length,
      horizon_ms: this.o.horizonMs,
      to_replay: [...this.parts.values()].reduce((n, s) => n + Math.max(0, s.startHigh - s.position), 0),
    });
    this.checkWarm();
    this.running = true;
    this.loop = this.run();
    this.lagTimer = setInterval(() => void this.updateLag(), 5_000);
    this.lagTimer.unref();
  }

  async stop(): Promise<void> {
    this.running = false;
    if (this.lagTimer) clearInterval(this.lagTimer);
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
        this.log.warn('aggregates consume failed', { error: (e as Error).message });
        await new Promise((r) => setTimeout(r, 500));
        continue;
      }
      const eofs = this.pendingEof;
      this.pendingEof = [];
      if (batch.length > 0) await this.handle(batch);
      for (const e of eofs) this.eof(e.partition, e.offset);
      if (batch.length === 0) continue;
      // Let I/O (sockets, timers) run between batches, so warm-up never starves the HTTP server.
      await new Promise((r) => setImmediate(r));
    }
  }

  private async handle(batch: any[]): Promise<void> {
    await this.serde.prefetch(batch.map((m) => m.value)).catch(() => undefined);
    for (const m of batch) {
      const st = this.parts.get(m.partition);
      if (st) st.position = Number(m.offset) + 1;
      this.metrics.recordsIn.labels(this.o.topic).inc();
      this.metrics.sourceBytesIn.labels(this.o.topic).inc((m.value?.length ?? 0) + (m.key?.length ?? 0));
      if (!this.warmedUp) {
        this.warmRecords++;
        this.metrics.warmupRecords.inc();
      }
      if (m.value) {
        let r: AggregateIn | null = null;
        try {
          r = this.serde.decode(m.value);
        } catch {
          this.metrics.decodeErrors.inc();
        }
        if (r) {
          const reserved = this.o.isReserved(r.tenant_id);
          this.o.pipeline?.onRecord(r, reserved);
          if (reserved) this.metrics.recordsDropped.labels('reserved_tenant').inc();
          else if (this.o.accept && !this.o.accept(r.tenant_id)) this.metrics.recordsDropped.labels('tenant_filter').inc();
          else {
            const out = this.store.apply(r);
            if (out === 'applied') this.metrics.cellsChanged.inc();
            else this.metrics.recordsDropped.labels(out).inc();
          }
        }
      }
      if (st && !st.warm && st.position >= st.startHigh) {
        st.warm = true;
        this.checkWarm();
      }
    }
    this.metrics.stateCells.set(this.store.cells);
    this.metrics.stateTenants.set(this.store.tenantCount);
  }

  private eof(partition: number, offset: number): void {
    const st = this.parts.get(partition);
    if (!st) return;
    if (offset > st.position) st.position = offset;
    if (!st.warm) {
      // At the end of the log: whatever the start high was (compaction can leave gaps at the tail), we are caught up.
      st.warm = true;
      this.checkWarm();
    }
  }

  private checkWarm(): void {
    if (this.warmedAt !== null) return;
    for (const s of this.parts.values()) if (!s.warm) return;
    this.warmedAt = Date.now();
    const seconds = (this.warmedAt - this.warmStartedAt) / 1000;
    this.metrics.warmupSeconds.set(seconds);
    this.o.pipeline?.setConsumer(0, true);
    this.log.info('warm-up complete', { seconds, records: this.warmRecords, cells: this.store.cells, tenants: this.store.tenantCount });
  }

  private async updateLag(): Promise<void> {
    let total = 0;
    let known = true;
    for (const [p, s] of this.parts) {
      try {
        const w: any = await call((cb) => this.consumer.queryWatermarkOffsets(this.o.topic, p, 2_000, cb));
        const lag = Math.max(0, Number(w.highOffset) - s.position);
        this.metrics.consumerLag.labels(String(p)).set(lag);
        total += lag;
      } catch {
        known = false; // next round
      }
    }
    if (known) this.o.pipeline?.setConsumer(total, this.warmedUp);
  }

  /** When warm-up finished (epoch ms), null before. */
  get warmedAtMs(): number | null {
    return this.warmedAt;
  }
}
