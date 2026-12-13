import { Global, Module } from '@nestjs/common';
import { Registry } from '@prometheus-io/client';
import { KafkaMetrics } from './kafka-metrics.js';
import { newRegistry, registerBuildInfo, serviceIdentity } from '@eventpulse/metrics';
import { instrumentKafkaClients } from '@eventpulse/kafka-config';

/** The one Prometheus registry of the process, plus the Kafka/batcher metrics that feed it (S2-F6). */
@Global()
@Module({
  providers: [
    // Stage 7 step 2a: ep_build_info and the standard Kafka metrics are registered with the registry itself, before any
    // provider creates a Kafka client (packages/metrics, packages/kafka-config instrumentKafkaClients)
    {
      provide: Registry,
      useFactory: () => {
        const r = newRegistry(); // OpenMetrics: exemplars (Stage 7 step 2b)
        const id = serviceIdentity('ingest-api');
        registerBuildInfo(r, id);
        instrumentKafkaClients(r, id.service);
        return r;
      },
    },
    { provide: KafkaMetrics, inject: [Registry], useFactory: (r: Registry) => new KafkaMetrics(r) },
  ],
  exports: [Registry, KafkaMetrics],
})
export class MetricsCoreModule {}
