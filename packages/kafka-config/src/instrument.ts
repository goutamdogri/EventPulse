// Standard Kafka client metrics for every producer and consumer of a process (Stage 7 step 2a, S7-F8).
//
// A service calls instrumentKafkaClients(registry, service) once at startup, before it creates its clients; from then
// on createKafka() returns a client whose producers and consumers record packages/metrics' KafkaClientMetrics:
//   producer.send()               ep_producer_records_total{topic,outcome}, ep_producer_ack_duration_seconds{topic}
//   consumer.run({ eachBatch })   ep_consumer_records_total{topic,outcome}, ep_consumer_batch_duration_seconds{topic},
//                                 ep_consumer_lag{topic,partition} (high watermark - next offset after the batch)
//   consumer.run({ eachMessage }) records and duration (no high watermark there, so no lag)
//   assignment (polled every 2 s) ep_consumer_rebalances_total{group,reason}, ep_consumer_assigned_partitions{group}
// The service code is unchanged: no consumer or producer had to be touched, and a new one is covered by default.
import { KafkaClientMetrics } from '@eventpulse/metrics';
import type { Registry } from '@prometheus-io/client';

let metrics: KafkaClientMetrics | null = null;

export function instrumentKafkaClients(registry: Registry, service: string): KafkaClientMetrics {
  metrics = new KafkaClientMetrics(registry, service);
  return metrics;
}

/** Tests: stop instrumenting new clients. */
export function resetKafkaInstrumentation(): void {
  metrics = null;
}

export const kafkaInstrumentation = (): KafkaClientMetrics | null => metrics;

const seconds = (t0: bigint) => Number(process.hrtime.bigint() - t0) / 1e9;

interface SendRecord {
  topic: string;
  messages: unknown[];
}

export function instrumentProducer<P extends { send: (r: any) => Promise<any> }>(p: P, m: KafkaClientMetrics): P {
  const send = p.send.bind(p);
  p.send = (async (record: SendRecord) => {
    const t0 = process.hrtime.bigint();
    const n = record?.messages?.length ?? 0;
    try {
      const r = await send(record);
      m.producerRecords.labels(m.service, record.topic, 'ok').inc(n);
      m.producerAck.labels(m.service, record.topic).observe(seconds(t0));
      return r;
    } catch (e) {
      m.producerRecords.labels(m.service, record.topic, 'error').inc(n);
      throw e;
    }
  }) as P['send'];
  return p;
}

/** Assigned partitions per (group, consumer instance), summed into the gauge per group. */
const assignedByGroup = new Map<string, Map<object, number>>();

function setAssigned(m: KafkaClientMetrics, group: string, owner: object, n: number | null) {
  const per = assignedByGroup.get(group) ?? new Map<object, number>();
  if (n === null) per.delete(owner);
  else per.set(owner, n);
  assignedByGroup.set(group, per);
  m.assigned.labels(m.service, group).set([...per.values()].reduce((a, b) => a + b, 0));
}

export function instrumentConsumer<C extends { run: (cfg: any) => Promise<any>; connect: () => Promise<any>; disconnect: () => Promise<any>; assignment: () => Array<{ topic: string; partition: number }> }>(
  c: C,
  m: KafkaClientMetrics,
  group: string,
  pollMs = 2_000,
): C {
  const run = c.run.bind(c);
  c.run = ((cfg: any) =>
    run({
      ...cfg,
      ...(cfg?.eachBatch
        ? {
            eachBatch: async (payload: any) => {
              const b = payload.batch;
              const t0 = process.hrtime.bigint();
              const n = b.messages?.length ?? 0;
              try {
                const r = await cfg.eachBatch(payload);
                m.consumerRecords.labels(m.service, b.topic, 'ok').inc(n);
                return r;
              } catch (e) {
                m.consumerRecords.labels(m.service, b.topic, 'error').inc(n);
                throw e;
              } finally {
                m.consumerBatch.labels(m.service, b.topic).observe(seconds(t0));
                if (n > 0 && b.highWatermark !== undefined && b.highWatermark !== null) {
                  const next = Number(b.messages[n - 1].offset) + 1;
                  m.consumerLag.labels(m.service, b.topic, String(b.partition)).set(Math.max(0, Number(b.highWatermark) - next));
                }
              }
            },
          }
        : {}),
      ...(cfg?.eachMessage
        ? {
            eachMessage: async (payload: any) => {
              const t0 = process.hrtime.bigint();
              try {
                const r = await cfg.eachMessage(payload);
                m.consumerRecords.labels(m.service, payload.topic, 'ok').inc();
                return r;
              } catch (e) {
                m.consumerRecords.labels(m.service, payload.topic, 'error').inc();
                throw e;
              } finally {
                m.consumerBatch.labels(m.service, payload.topic).observe(seconds(t0));
              }
            },
          }
        : {}),
    })) as C['run'];

  let timer: NodeJS.Timeout | undefined;
  let prev = new Set<string>();
  const poll = () => {
    let now: Set<string>;
    try {
      now = new Set(c.assignment().map((a) => `${a.topic}:${a.partition}`));
    } catch {
      return; // not connected (yet)
    }
    const added = [...now].filter((k) => !prev.has(k)).length;
    const removed = [...prev].filter((k) => !now.has(k)).length;
    if (added > 0) m.rebalances.labels(m.service, group, 'assign').inc();
    if (removed > 0) m.rebalances.labels(m.service, group, 'revoke').inc();
    prev = now;
    setAssigned(m, group, c, now.size);
  };
  const connect = c.connect.bind(c);
  c.connect = (async () => {
    const r = await connect();
    if (!timer) {
      timer = setInterval(poll, pollMs);
      timer.unref?.();
    }
    return r;
  }) as C['connect'];
  const disconnect = c.disconnect.bind(c);
  c.disconnect = (async () => {
    if (timer) clearInterval(timer);
    timer = undefined;
    setAssigned(m, group, c, null);
    return disconnect();
  }) as C['disconnect'];
  return c;
}

/** The consumer group of a consumer config (KafkaJS-compatible or librdkafka style). */
export const groupOfConfig = (config: any): string => String(config?.kafkaJS?.groupId ?? config?.['group.id'] ?? 'unknown');
