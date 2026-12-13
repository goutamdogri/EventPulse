// /metrics of sink-clickhouse (S4-F1). Prefix ep_ch_sink_, label role (raw now; late and agg in steps 4 and 6).

import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from '@prometheus-io/client';
import type { FlushReason } from './raw/buffer.js';
import { newRegistry } from '@eventpulse/metrics';

export class SinkMetrics {
  readonly registry = newRegistry(); // OpenMetrics: exemplars (Stage 7 step 2b)
  readonly rowsInserted: Counter;
  readonly rowsDeduplicated: Counter;
  readonly batches: Counter;
  readonly batchRows: Histogram;
  readonly batchBytes: Histogram;
  readonly insertDuration: Histogram;
  readonly flushReasons: Counter;
  readonly retries: Counter;
  readonly dlq: Counter;
  readonly dedupTokenHits: Counter;
  readonly bufferedRows: Gauge;
  readonly consumerLag: Gauge;
  readonly pausedPartitions: Gauge;
  readonly clickhouseUp: Gauge;
  readonly ingestToStored: Histogram;
  readonly rebalances: Counter;
  readonly aggRowsByKind: Counter;
  readonly aggVisibilityLag: Histogram;
  readonly dlqSize: Gauge;
  readonly dlqOldest: Gauge;

  constructor() {
    collectDefaultMetrics({ register: this.registry });
    const registers = [this.registry];
    const role = ['role'];
    this.rowsInserted = new Counter({ name: 'ep_ch_sink_rows_inserted_total', help: 'Rows ClickHouse reports as written (blocks dropped by the dedup token excluded).', labelNames: role, registers });
    this.rowsDeduplicated = new Counter({
      name: 'ep_ch_sink_rows_deduplicated_total',
      help: 'Rows sent but not written because their block repeated an earlier insert_deduplication_token (a retried batch).',
      labelNames: role,
      registers,
    });
    this.batches = new Counter({ name: 'ep_ch_sink_batches_total', help: 'Batches by outcome: ok, bisected (a data error split it), failed (will be retried).', labelNames: ['role', 'outcome'], registers });
    this.batchRows = new Histogram({ name: 'ep_ch_sink_batch_rows', help: 'Records per flushed batch.', labelNames: role, buckets: [1, 10, 100, 500, 1000, 2500, 5000, 10000, 25000, 50000, 100000], registers });
    this.batchBytes = new Histogram({
      name: 'ep_ch_sink_batch_bytes',
      help: 'Record value bytes per flushed batch.',
      labelNames: role,
      buckets: [1e3, 1e4, 1e5, 5e5, 1e6, 4e6, 16e6, 64e6],
      registers,
    });
    this.insertDuration = new Histogram({
      name: 'ep_ch_sink_insert_duration_seconds',
      help: 'Time of the INSERT call(s) of one batch (ClickHouse ack included).',
      labelNames: role,
      buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30],
      registers,
    });
    this.flushReasons = new Counter({ name: 'ep_ch_sink_flush_reason_total', help: 'Why a batch was flushed: rows, bytes, time, shutdown, retry.', labelNames: ['role', 'reason'], registers });
    this.retries = new Counter({ name: 'ep_ch_sink_retries_total', help: 'Failed batch attempts that will be retried (same batch, same token), by error name.', labelNames: ['role', 'error'], registers });
    this.dlq = new Counter({ name: 'ep_ch_sink_dlq_total', help: 'Records dead-lettered (events.dlq + dlq_meta), by reason.', labelNames: ['role', 'reason'], registers });
    this.dedupTokenHits = new Counter({ name: 'ep_ch_sink_dedup_token_hits_total', help: 'INSERT blocks ClickHouse dropped entirely as duplicates of an earlier block with the same token.', labelNames: role, registers });
    this.bufferedRows = new Gauge({ name: 'ep_ch_sink_buffered_rows', help: 'Records buffered in memory, not inserted yet.', labelNames: ['role', 'partition'], registers });
    this.consumerLag = new Gauge({ name: 'ep_ch_sink_consumer_lag', help: 'Log end offset minus the committed offset of the group, per partition (polled every LAG_POLL_MS).', labelNames: ['role', 'partition'], registers });
    this.pausedPartitions = new Gauge({ name: 'ep_ch_sink_paused_partitions', help: 'Partitions paused while a failed batch waits for its retry (or the buffer is full).', labelNames: role, registers });
    this.clickhouseUp = new Gauge({ name: 'ep_ch_sink_clickhouse_up', help: '1 if the last ClickHouse ping or insert succeeded.', registers });
    this.ingestToStored = new Histogram({
      name: 'ep_ch_sink_ingest_to_stored_seconds',
      help: 'received_at (API) -> row stored in events_raw (insert acked). Freshness of the raw layer.',
      labelNames: role,
      buckets: [0.05, 0.1, 0.25, 0.5, 1, 2, 3, 5, 10, 30, 60, 300, 1800],
      registers,
    });
    // S4-F9: moved here from consumer-sink (the DLQ runbook's trigger). Polled from dlq_meta every DLQ_SIZE_POLL_MS.
    this.dlqSize = new Gauge({ name: 'ep_dlq_size', help: 'Dead-lettered source records not replayed yet (dlq_meta, every sink and role).', registers });
    this.dlqOldest = new Gauge({ name: 'ep_dlq_oldest_unreplayed_age_seconds', help: 'Age of the oldest dead letter not replayed yet (0 when none).', registers });
    this.rebalances = new Counter({ name: 'ep_ch_sink_rebalances_total', help: 'Partition assignments and revocations.', labelNames: ['role', 'kind'], registers });
    this.aggRowsByKind = new Counter({ name: 'ep_ch_sink_agg_rows_by_kind_total', help: 'Path B rows inserted by the agg role, by emission kind (early, final, late_update) and table.', labelNames: ['kind', 'table'], registers });
    this.aggVisibilityLag = new Histogram({
      name: 'ep_ch_sink_agg_visibility_lag_seconds',
      help: 'Path B insert acked minus max_received_at of the row: how long after the newest counted event its aggregate became queryable (passive freshness, S4-F8).',
      labelNames: ['table'],
      buckets: [0.25, 0.5, 1, 2, 3, 5, 10, 15, 30, 60, 120, 300, 900, 3600],
      registers,
    });
  }

  flushed(role: string, reason: FlushReason) {
    this.flushReasons.labels(role, reason).inc();
  }
}
