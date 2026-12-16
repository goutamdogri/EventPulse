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
  readonly watermark: Gauge;
  readonly watermarkLag: Gauge;
  readonly partitionIdle: Gauge;
  readonly openWindows: Gauge;
  readonly fired: Counter;
  readonly evicted: Counter;
  readonly lateEvents: Counter;
  readonly sideOutput: Counter;
  readonly watermarkPartial: Gauge;
  readonly emits: Counter;
  readonly reemits: Counter;
  readonly emitBatchSize: Histogram;
  readonly emitLatency: Histogram;
  readonly pendingEmits: Gauge;
  readonly dedupEntries: Gauge;
  readonly checkpointDuration: Histogram;
  readonly checkpointSize: Gauge;
  readonly checkpointBytes: Counter;
  readonly lateWindows: Counter;
  readonly partitionBusy: Counter;
  readonly checkpointInterval: Histogram;
  readonly checkpoints: Counter;
  readonly recoveryDuration: Histogram;
  readonly replayedEvents: Counter;
  readonly restores: Counter;
  readonly restoreDuration: Histogram;
  readonly restoring: Gauge;
  readonly duplicates: Counter;
  readonly earlyCoalesced: Counter;
  readonly emitErrors: Counter;
  readonly backpressured: Counter;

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
    // W4: the batch histogram has no partition label, so a hot partition's share of the processing time needs its own counter.
    this.partitionBusy = new Counter({ name: 'ep_processor_partition_busy_seconds_total', help: 'Wall time spent handling fetched batches (decode, merge, fire, flush of that partition), per source partition.', labelNames: ['partition'], registers });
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
    this.watermark = new Gauge({
      name: 'ep_processor_watermark_ms',
      help: 'Watermark (UTC epoch ms): scope=global (the minimum over active partitions, monotonic) or scope=partition (max occurred_at - OUT_OF_ORDERNESS_MS). Unset before it is known.',
      labelNames: ['scope', 'partition'],
      registers,
    });
    this.watermarkLag = new Gauge({ name: 'ep_processor_watermark_lag_seconds', help: 'Wall clock minus the global watermark. Grows when a partition holds the watermark back (W4) or when events arrive late.', registers });
    this.partitionIdle = new Gauge({ name: 'ep_processor_partition_idle', help: '1 if the partition is idle (silent for IDLE_TIMEOUT_MS and caught up) and left out of the watermark minimum.', labelNames: ['partition'], registers });
    this.openWindows = new Gauge({ name: 'ep_processor_open_windows', help: 'Windows not fired yet (the watermark has not passed their end), per window spec.', labelNames: ['window'], registers });
    this.fired = new Counter({ name: 'ep_processor_fired_windows_total', help: 'Windows fired (watermark >= end), per window spec.', labelNames: ['window'], registers });
    this.evicted = new Counter({ name: 'ep_processor_evicted_windows_total', help: 'Windows evicted (watermark >= end + ALLOWED_LATENESS_MS), per window spec.', labelNames: ['window'], registers });
    // W3: late_events_total counts an event once; an event can be accepted by its 1h window and rejected by its 1m
    // window, so the decision per window spec needs its own counter.
    this.lateWindows = new Counter({
      name: 'ep_processor_late_windows_total',
      help: 'Late events per window spec and decision: accepted (at least one of its windows of that spec was fired but still kept) or rejected (at least one was beyond the allowed lateness). One event can count in several specs.',
      labelNames: ['window', 'outcome'],
      registers,
    });
    this.lateEvents = new Counter({
      name: 'ep_processor_late_events_total',
      help: 'Events with at least one window whose end the watermark had passed, by lateness (watermark - occurred_at) bucket and outcome: accepted (within the allowed lateness) or side_output.',
      labelNames: ['bucket', 'outcome'],
      registers,
    });
    this.sideOutput = new Counter({ name: 'ep_processor_side_output_total', help: 'Records produced to the side output (events.late), by reason.', labelNames: ['reason'], registers });
    this.emits = new Counter({ name: 'ep_processor_emits_total', help: 'Aggregate records acknowledged by aggregates.out, by kind (early, final, late_update) and window spec.', labelNames: ['kind', 'window'], registers });
    this.reemits = new Counter({ name: 'ep_processor_reemits_total', help: 'Late updates (a fired window changed by a late event within the lateness), per window spec.', labelNames: ['window'], registers });
    this.emitBatchSize = new Histogram({ name: 'ep_processor_emit_batch_size', help: 'Aggregate records per produce call.', buckets: [1, 10, 50, 100, 500, 1000, 5000], registers });
    this.emitLatency = new Histogram({
      name: 'ep_processor_emit_latency_seconds',
      help: 'A window became dirty (an event or its firing) -> its record acknowledged by Kafka. Early records include the throttle.',
      buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30],
      registers,
    });
    this.pendingEmits = new Gauge({ name: 'ep_processor_pending_emits', help: 'Records of a partition waiting to be published (aggregates + side output + dead letters).', labelNames: ['partition'], registers });
    this.earlyCoalesced = new Counter({ name: 'ep_processor_early_emit_coalesced_total', help: 'Events merged into an open window that was already waiting for its early record (no record of their own).', registers });
    this.emitErrors = new Counter({ name: 'ep_processor_emit_errors_total', help: 'Output flushes that failed (kept and retried on the next tick).', registers });
    this.backpressured = new Counter({ name: 'ep_processor_backpressure_pauses_total', help: 'Times a partition was paused because its outbox exceeded MAX_PENDING_EMITS.', registers });
    this.dedupEntries = new Gauge({ name: 'ep_processor_dedup_entries', help: 'Event ids held by the dedup index, per partition (bounded by largest window + ALLOWED_LATENESS_MS of event time).', labelNames: ['partition'], registers });
    this.duplicates = new Counter({ name: 'ep_processor_duplicates_total', help: 'Events skipped because their tenant|event_id was already merged in the partition (PROCESSOR_DEDUP).', labelNames: ['partition'], registers });
    this.checkpointDuration = new Histogram({ name: 'ep_processor_checkpoint_duration_seconds', help: 'Serialize + the fenced Postgres transaction, per partition checkpoint.', buckets: [0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5], registers });
    this.checkpointSize = new Gauge({ name: 'ep_processor_checkpoint_size_bytes', help: 'Size of the last checkpoint blob (gzip), per partition.', labelNames: ['partition'], registers });
    this.checkpointInterval = new Histogram({ name: 'ep_processor_checkpoint_interval_seconds', help: 'Actual time between two checkpoints of a partition.', buckets: [0.1, 0.5, 1, 2, 5, 10, 30, 60, 300], registers });
    this.checkpoints = new Counter({ name: 'ep_processor_checkpoints_total', help: 'Checkpoint attempts by outcome: ok, fenced (another instance wrote since: the partition is dropped), error.', labelNames: ['outcome'], registers });
    this.recoveryDuration = new Histogram({ name: 'ep_processor_recovery_duration_seconds', help: 'Assignment -> restored and caught up to the log end seen at the restore.', buckets: [0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 300], registers });
    this.replayedEvents = new Counter({ name: 'ep_processor_replayed_events_total', help: 'Records between the restored checkpoint offset and the log end at the restore (re-read after a crash or rebalance).', registers });
    // W2: the write cost of checkpoints as a rate (the size gauge only shows the last blob), and the restore part of a
    // recovery (load + decode + claim) apart from the catch-up.
    this.checkpointBytes = new Counter({ name: 'ep_processor_checkpoint_bytes_total', help: 'Bytes of checkpoint blobs (gzip) written by successful checkpoints, all partitions.', registers });
    this.restoreDuration = new Histogram({ name: 'ep_processor_restore_duration_seconds', help: 'Assignment -> checkpoint loaded, decoded, claimed and the engine rebuilt (the restore alone, without the catch-up), per restored partition.', buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10], registers });
    this.restores = new Counter({ name: 'ep_processor_restore_total', help: 'Partition assignments by outcome: restored, fresh (no checkpoint), reset (ON_CONFIG_CHANGE=reset), refused, corrupt, fenced.', labelNames: ['outcome'], registers });
    this.restoring = new Gauge({ name: 'ep_processor_restoring_partitions', help: 'Partitions being restored (not ready).', registers });
    this.watermarkPartial = new Gauge({
      name: 'ep_processor_watermark_partial',
      help: '1 if this instance owns only some partitions of the topic: its watermark ignores the others (until step 7 shares watermarks).',
      registers,
    });
  }
}
