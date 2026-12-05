// tenant-migrator metrics (Stage 6, step 6a, S6-F6).
//
//   ep_migration_state{migration,tenant,state}      1 for the state each active migration is in (this worker's)
//   ep_migration_rows_copied_total{table}            rows upserted on targets by the copy
//   ep_migration_rows_per_second                    copy rate of the last batch
//   ep_migration_changelog_applied_total             changelog keys applied by the catch-up
//   ep_migration_changelog_lag_rows{migration}       changelog rows of the tenant not applied yet
//   ep_migration_duration_seconds{phase}             planned (capture + in-flight wait), copying, abort
//   ep_migration_lease_lost_total                    a worker found its lease taken over (it stopped)
//   ep_migration_handler_errors_total{state}         a handler failed (retried after MIGRATION_RETRY_MS)
// The capture trigger's own overhead is measured offline (docs/generated/migration-capture.json): a trigger cannot
// report to this process.
import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from '@prometheus-io/client';

export class MigratorMetrics {
  readonly registry = new Registry();
  readonly state: Gauge<string>;
  readonly rowsCopied: Counter<string>;
  readonly rowsPerSecond: Gauge<string>;
  readonly applied: Counter<string>;
  readonly lag: Gauge<string>;
  readonly duration: Histogram<string>;
  readonly leaseLost: Counter<string>;
  readonly handlerErrors: Counter<string>;

  constructor() {
    collectDefaultMetrics({ register: this.registry });
    const registers = [this.registry];
    this.state = new Gauge({ name: 'ep_migration_state', help: '1 for the state each migration worked on here is in.', labelNames: ['migration', 'tenant', 'state'], registers });
    this.rowsCopied = new Counter({ name: 'ep_migration_rows_copied_total', help: 'Rows upserted on a target by the copy, by table.', labelNames: ['table'], registers });
    this.rowsPerSecond = new Gauge({ name: 'ep_migration_rows_per_second', help: 'Copy rate of the last batch (rows/s).', registers });
    this.applied = new Counter({ name: 'ep_migration_changelog_applied_total', help: 'Changelog keys applied to targets by the catch-up (re-read current source row: upsert or delete).', registers });
    this.lag = new Gauge({ name: 'ep_migration_changelog_lag_rows', help: 'Changelog rows of the tenant not applied yet.', labelNames: ['migration'], registers });
    this.duration = new Histogram({ name: 'ep_migration_duration_seconds', help: 'Duration of a migration phase.', labelNames: ['phase'], buckets: [0.1, 0.5, 1, 2, 5, 10, 30, 60, 300, 1800, 3600], registers });
    this.leaseLost = new Counter({ name: 'ep_migration_lease_lost_total', help: 'A worker found its lease taken over (another worker or an operator) and stopped.', registers });
    this.handlerErrors = new Counter({ name: 'ep_migration_handler_errors_total', help: 'Handler failures by state (retried after MIGRATION_RETRY_MS).', labelNames: ['state'], registers });
  }

  setState(migration: string, tenant: string, state: string | null) {
    for (const s of ['PLANNED', 'COPYING', 'DUAL_WRITE', 'VERIFYING', 'CUTOVER', 'CLEANUP', 'DONE', 'ABORTING', 'ABORTED']) this.state.labels(migration, tenant, s).set(s === state ? 1 : 0);
  }
}
