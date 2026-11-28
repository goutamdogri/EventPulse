// /metrics of the processor (S4-F2). Prefix ep_processor_. Events per second = rate(ep_processor_events_total[1m]).

import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from '@prometheus-io/client';

export class ProcessorMetrics {
  readonly registry = new Registry();
  readonly events: Counter;
  readonly assignments: Counter;
  readonly stateEntries: Gauge;
  readonly stateBytes: Gauge;
  readonly batchDuration: Histogram;
  readonly decodeErrors: Counter;
  readonly stateLimitRejections: Counter;
  readonly dlq: Counter;
  readonly consumerLag: Gauge;
  readonly rebuilds: Counter;
  readonly assignedPartitions: Gauge;

  constructor() {
    collectDefaultMetrics({ register: this.registry });
    const registers = [this.registry];
    this.events = new Counter({ name: 'ep_processor_events_total', help: 'Events merged into window state, per source partition.', labelNames: ['partition'], registers });
    this.assignments = new Counter({ name: 'ep_processor_window_assignments_total', help: 'Event-to-window assignments, per window spec (1 per event for tumbling, size/slide for sliding).', labelNames: ['window'], registers });
    this.stateEntries = new Gauge({ name: 'ep_processor_state_entries', help: 'Live window entries, per partition and window spec.', labelNames: ['partition', 'window'], registers });
    this.stateBytes = new Gauge({ name: 'ep_processor_state_bytes_estimate', help: 'Rough heap estimate of the window state, per partition (keys + a fixed per-entry overhead).', labelNames: ['partition'], registers });
    this.batchDuration = new Histogram({
      name: 'ep_processor_process_batch_duration_seconds',
      help: 'Time to decode and merge one fetched batch of one partition.',
      buckets: [0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5],
      registers,
    });
    this.decodeErrors = new Counter({ name: 'ep_processor_decode_errors_total', help: 'Records that could not be decoded or validated (dead-lettered), by reason.', labelNames: ['reason'], registers });
    this.stateLimitRejections = new Counter({
      name: 'ep_processor_state_limit_rejections_total',
      help: 'Events that needed a NEW window key while the partition state was full (PROCESSOR_MAX_KEYS_PER_PARTITION), per window spec.',
      labelNames: ['window'],
      registers,
    });
    this.dlq = new Counter({ name: 'ep_processor_dlq_total', help: 'Records dead-lettered by the processor, by reason.', labelNames: ['reason'], registers });
    this.consumerLag = new Gauge({ name: 'ep_processor_consumer_lag', help: 'Log end offset minus the committed offset of the group, per partition.', labelNames: ['partition'], registers });
    this.rebuilds = new Counter({ name: 'ep_processor_partition_rebuilds_total', help: 'Partitions assigned and rebuilt from their earliest offset (v1: state is in memory only).', registers });
    this.assignedPartitions = new Gauge({ name: 'ep_processor_assigned_partitions', help: 'Partitions of the source topic this instance owns.', registers });
  }
}
