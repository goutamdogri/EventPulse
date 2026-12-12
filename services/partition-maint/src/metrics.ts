// partition-maint metrics (Stage 6, step 3b, S6-F1). Labels: db (core, s2, ...), table.
//
//   ep_partition_count{db,table}                       attached period partitions (DEFAULT not counted)
//   ep_partition_bytes{db,table,partition}             pg_total_relation_size of each partition
//   ep_partition_future_coverage_seconds{db,table}     how far ahead of now partitions exist without a gap
//   ep_partition_default_rows{db,table}                rows in the DEFAULT partition after the pass (should be 0)
//   ep_partition_retention_skipped_total{db,table,reason}   expired partitions kept: unpublished_rows,
//                                                      unreplayed_dead_letters, detached_not_expired, locked, ...
//   ep_partition_ops_total{db,table,op,result}         op = create | split | detach | drop; result = ok | error | locked
//   ep_partition_ddl_duration_seconds{op}
//   ep_partition_rows_moved_total{db,table}            rows moved out of DEFAULT
//   ep_partition_maint_runs_total{db,result}           result = ok | error
//   ep_partition_maint_last_success_timestamp{db}      end of the last pass without error (seconds since epoch)

import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from '@prometheus-io/client';
import { newRegistry } from '@eventpulse/metrics';

export class MaintMetrics {
  readonly registry = newRegistry(); // OpenMetrics: exemplars (Stage 7 step 2b)
  readonly count: Gauge<'db' | 'table'>;
  readonly bytes: Gauge<'db' | 'table' | 'partition'>;
  readonly coverage: Gauge<'db' | 'table'>;
  readonly defaultRows: Gauge<'db' | 'table'>;
  readonly skipped: Counter<'db' | 'table' | 'reason'>;
  readonly ops: Counter<'db' | 'table' | 'op' | 'result'>;
  readonly ddlSeconds: Histogram<'op'>;
  readonly moved: Counter<'db' | 'table'>;
  readonly runs: Counter<'db' | 'result'>;
  readonly lastSuccess: Gauge<'db'>;

  constructor() {
    collectDefaultMetrics({ register: this.registry });
    const registers = [this.registry];
    this.count = new Gauge({ name: 'ep_partition_count', help: 'Attached period partitions (DEFAULT not counted).', labelNames: ['db', 'table'], registers });
    this.bytes = new Gauge({ name: 'ep_partition_bytes', help: 'pg_total_relation_size of each partition.', labelNames: ['db', 'table', 'partition'], registers });
    this.coverage = new Gauge({ name: 'ep_partition_future_coverage_seconds', help: 'How far ahead of now partitions exist without a gap (0 when the current period has none).', labelNames: ['db', 'table'], registers });
    this.defaultRows = new Gauge({ name: 'ep_partition_default_rows', help: 'Rows in the DEFAULT partition after the last pass (should be 0).', labelNames: ['db', 'table'], registers });
    this.skipped = new Counter({ name: 'ep_partition_retention_skipped_total', help: 'Expired or due partitions kept, by reason.', labelNames: ['db', 'table', 'reason'], registers });
    this.ops = new Counter({ name: 'ep_partition_ops_total', help: 'Partition DDL by op (create | split | detach | drop) and result (ok | error | locked).', labelNames: ['db', 'table', 'op', 'result'], registers });
    this.ddlSeconds = new Histogram({ name: 'ep_partition_ddl_duration_seconds', help: 'Duration of one partition DDL transaction.', labelNames: ['op'], buckets: [0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 2, 5, 10], registers });
    this.moved = new Counter({ name: 'ep_partition_rows_moved_total', help: 'Rows moved out of the DEFAULT partition.', labelNames: ['db', 'table'], registers });
    this.runs = new Counter({ name: 'ep_partition_maint_runs_total', help: 'Maintenance passes per database by result.', labelNames: ['db', 'result'], registers });
    this.lastSuccess = new Gauge({ name: 'ep_partition_maint_last_success_timestamp', help: 'End of the last pass without error, per database (seconds since epoch).', labelNames: ['db'], registers });
  }
}
