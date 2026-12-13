// Standard Kafka client metrics (Stage 7 step 2a, S7-F8), recorded by the instrumented clients of
// packages/kafka-config (instrumentKafkaClients): every consumer and producer of a process, the same names everywhere.
//
//   ep_consumer_records_total{service,topic,outcome}       records handed to the handler; outcome ok | error (threw)
//   ep_consumer_batch_duration_seconds{service,topic}      one eachBatch / eachMessage call
//   ep_consumer_lag{service,topic,partition}               the client's own view after each batch: high watermark -
//                                                          next offset (the kafka-exporter's view stays for KEDA)
//   ep_consumer_rebalances_total{service,group,reason}     assignment changes seen by the client; reason assign | revoke
//   ep_consumer_assigned_partitions{service,group}
//   ep_producer_records_total{service,topic,outcome}       outcome ok | error (the send rejected)
//   ep_producer_ack_duration_seconds{service,topic}        send() until the broker acknowledged
import { Counter, Gauge, Histogram } from '@prometheus-io/client';
import type { Registry } from '@prometheus-io/client';

const BATCH_BUCKETS = [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30];
const ACK_BUCKETS = [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10];

export class KafkaClientMetrics {
  readonly consumerRecords: Counter<'service' | 'topic' | 'outcome'>;
  readonly consumerBatch: Histogram<'service' | 'topic'>;
  readonly consumerLag: Gauge<'service' | 'topic' | 'partition'>;
  readonly rebalances: Counter<'service' | 'group' | 'reason'>;
  readonly assigned: Gauge<'service' | 'group'>;
  readonly producerRecords: Counter<'service' | 'topic' | 'outcome'>;
  readonly producerAck: Histogram<'service' | 'topic'>;

  constructor(
    registry: Registry,
    readonly service: string,
  ) {
    const registers = [registry];
    this.consumerRecords = new Counter({ name: 'ep_consumer_records_total', help: 'Kafka records handed to a consumer handler, by topic and outcome (ok | error).', labelNames: ['service', 'topic', 'outcome'], registers });
    this.consumerBatch = new Histogram({ name: 'ep_consumer_batch_duration_seconds', help: 'Duration of one consumer handler call (a batch, or one message), by topic.', labelNames: ['service', 'topic'], buckets: BATCH_BUCKETS, registers });
    this.consumerLag = new Gauge({ name: 'ep_consumer_lag', help: 'Records behind the high watermark, as the consumer saw it after its last batch, by topic and partition.', labelNames: ['service', 'topic', 'partition'], registers });
    this.rebalances = new Counter({ name: 'ep_consumer_rebalances_total', help: 'Partition assignment changes seen by this process, by group and reason (assign | revoke).', labelNames: ['service', 'group', 'reason'], registers });
    this.assigned = new Gauge({ name: 'ep_consumer_assigned_partitions', help: 'Partitions assigned to this process, by group.', labelNames: ['service', 'group'], registers });
    this.producerRecords = new Counter({ name: 'ep_producer_records_total', help: 'Records sent by this process, by topic and outcome (ok | error).', labelNames: ['service', 'topic', 'outcome'], registers });
    this.producerAck = new Histogram({ name: 'ep_producer_ack_duration_seconds', help: 'send() until the broker acknowledged, by topic.', labelNames: ['service', 'topic'], buckets: ACK_BUCKETS, registers });
  }
}
