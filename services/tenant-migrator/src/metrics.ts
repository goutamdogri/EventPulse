// tenant-migrator metrics (Stage 6, steps 6a-6b, S6-F6).
//
//   ep_migration_state{migration,tenant,state}      1 for the state each active migration is in (this worker's)
//   ep_migration_rows_copied_total{table}            rows upserted on targets by the copy
//   ep_migration_rows_per_second                    copy rate of the last batch
//   ep_migration_changelog_applied_total             changelog keys applied by the catch-up
//   ep_migration_changelog_lag_rows{migration}       changelog rows of the tenant not applied yet
//   ep_migration_duration_seconds{phase}             planned (capture + in-flight wait), copying, verifying, cutover, cleanup, abort
//   ep_migration_verify_total{phase,result}          step 6b: phase pre (VERIFYING) | final (in the freeze); result
//                                                    match | in_flight (differences that were pending changes) | mismatch
//   ep_migration_freeze_seconds                      step 6b: a cutover's write freeze (fence -> directory flip)
//   ep_migration_cutover_total{result}               flipped | freeze_exceeded | final_mismatch
//   ep_migration_cleanup_rows_deleted_total{table}   step 6b: the source's rows deleted after the safety period
//   ep_migration_lease_lost_total                    a worker found its lease taken over (it stopped)
//   ep_migration_handler_errors_total{state}         a handler failed (retried after MIGRATION_RETRY_MS)
// Step 9 (S6-F9), the rebalancer (leader only):
//   ep_rebalance_tenants{plan,state}                 a plan's tenants: queued | moving | moved | aborted
//   ep_rebalance_rows_moved_total                    rows copied + changelog keys applied of the plans' moved tenants
//   ep_rebalance_duration_seconds{scope}             scope plan (start -> DONE) | tenant (released -> directory flip)
//   ep_rebalance_paused{plan,reason}                 1 while a plan is PAUSED (reason: operator text or guard:<name>)
//   ep_rebalance_guard_value{guard}                  the last value of each guard rail (NaN = no data)
//   ep_rebalancer_leader                             1 on the tenant-migrator holding the 'rebalancer' lease
// The capture trigger's own overhead is measured offline (docs/generated/migration-capture.json): a trigger cannot
// report to this process.
import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from '@prometheus-io/client';
import { ALL_TENANTS, tenantLabelsEnabled } from '@eventpulse/metrics';
import { newRegistry } from '@eventpulse/metrics';

export class MigratorMetrics {
  readonly registry = newRegistry(); // OpenMetrics: exemplars (Stage 7 step 2b)
  readonly state: Gauge<string>;
  readonly rowsCopied: Counter<string>;
  readonly rowsPerSecond: Gauge<string>;
  readonly applied: Counter<string>;
  readonly lag: Gauge<string>;
  readonly duration: Histogram<string>;
  readonly leaseLost: Counter<string>;
  readonly verify: Counter<string>;
  readonly freeze: Histogram<string>;
  readonly cutover: Counter<string>;
  readonly cleaned: Counter<string>;
  readonly handlerErrors: Counter<string>;
  readonly rebalanceTenants: Gauge<string>;
  readonly rebalanceRows: Counter<string>;
  readonly rebalanceDuration: Histogram<string>;
  readonly rebalancePaused: Gauge<string>;
  readonly guardValue: Gauge<string>;
  readonly rebalancerLeader: Gauge<string>;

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
    this.verify = new Counter({ name: 'ep_migration_verify_total', help: 'Verifications by phase (pre | final) and result (match | in_flight | mismatch).', labelNames: ['phase', 'result'], registers });
    this.freeze = new Histogram({ name: 'ep_migration_freeze_seconds', help: 'Write freeze of a cutover: the freezing fence to the directory flip.', buckets: [0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10], registers });
    this.cutover = new Counter({ name: 'ep_migration_cutover_total', help: 'Cutover attempts by result (flipped | freeze_exceeded | final_mismatch).', labelNames: ['result'], registers });
    this.cleaned = new Counter({ name: 'ep_migration_cleanup_rows_deleted_total', help: 'Rows of moved tenants deleted on their old shard after the safety period, by table.', labelNames: ['table'], registers });
    this.rebalanceTenants = new Gauge({ name: 'ep_rebalance_tenants', help: 'Tenants of an open or just finished rebalance plan by state: queued | moving | moved | aborted.', labelNames: ['plan', 'state'], registers });
    this.rebalanceRows = new Counter({ name: 'ep_rebalance_rows_moved_total', help: 'Rows moved by rebalance plans (copied + changelog keys applied), counted when a tenant passes its cutover.', registers });
    this.rebalanceDuration = new Histogram({ name: 'ep_rebalance_duration_seconds', help: 'Rebalance durations: scope plan (started -> DONE) | tenant (released -> directory flip).', labelNames: ['scope'], buckets: [0.5, 1, 2, 5, 10, 30, 60, 120, 300, 900, 1800, 3600, 7200], registers });
    this.rebalancePaused = new Gauge({ name: 'ep_rebalance_paused', help: '1 while a rebalance plan is PAUSED, by reason (an operator text or guard:<name>).', labelNames: ['plan', 'reason'], registers });
    this.guardValue = new Gauge({ name: 'ep_rebalance_guard_value', help: 'Last value of each rebalance guard rail (NaN: no data).', labelNames: ['guard'], registers });
    this.rebalancerLeader = new Gauge({ name: 'ep_rebalancer_leader', help: '1 when this tenant-migrator holds the rebalancer lease.', registers });
    this.handlerErrors = new Counter({ name: 'ep_migration_handler_errors_total', help: 'Handler failures by state (retried after MIGRATION_RETRY_MS).', labelNames: ['state'], registers });
  }

  private readonly tenantLabelsOn = tenantLabelsEnabled();

  setState(migration: string, tenantId: string, state: string | null) {
    const tenant = this.tenantLabelsOn ? tenantId : ALL_TENANTS; // METRICS_TENANT_LABELS=off: the migration id identifies it
    for (const s of ['PLANNED', 'COPYING', 'DUAL_WRITE', 'VERIFYING', 'CUTOVER', 'CLEANUP', 'DONE', 'ABORTING', 'ABORTED']) this.state.labels(migration, tenant, s).set(s === state ? 1 : 0);
  }
}
