// ep_rule_* (S5-F7, step 8b); ep_agg_* (S6-F7, step 7b): the partial / merge view of the assembled windows.
import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from '@prometheus-io/client';
import { ALL_TENANTS, tenantLabelsEnabled } from '@eventpulse/metrics';
import { newRegistry } from '@eventpulse/metrics';

export class EngineMetrics {
  readonly registry = newRegistry(); // OpenMetrics: exemplars (Stage 7 step 2b)
  readonly evaluations: Counter<string>;
  readonly evaluationLag: Histogram<string>;
  readonly transitions: Counter<string>;
  readonly suppressed: Counter<string>;
  readonly lateUpdates: Counter<string>;
  readonly records: Counter<string>;
  readonly openWindows: Gauge<string>;
  readonly rulesLoaded: Gauge<string>;
  readonly evalWatermark: Gauge<string>;
  readonly reloads: Counter<string>;
  readonly isLeader: Gauge<string>;
  readonly assignedPartitions: Gauge<string>;
  readonly fencedWrites: Counter<string>;
  readonly claims: Counter<string>;
  readonly misplaced: Counter<string>;
  readonly ticks: Counter<string>;
  readonly gapSkipped: Counter<string>;
  readonly mirrorErrors: Counter<string>;
  readonly mirrorRefreshes: Counter<string>;
  readonly actions: Counter<string>;
  readonly actionsSuppressed: Counter<string>;
  readonly partialsPerWindow: Histogram<string>;
  readonly mergeLag: Histogram<string>;
  private readonly tenantLabels = new Set<string>();

  /** The first 500 tenants keep their label; the rest are __other__. */
  private readonly tenantLabelsOn = tenantLabelsEnabled();

  tenant(t: string): string {
    if (!this.tenantLabelsOn) return ALL_TENANTS; // METRICS_TENANT_LABELS=off
    if (this.tenantLabels.has(t)) return t;
    if (this.tenantLabels.size < 500) {
      this.tenantLabels.add(t);
      return t;
    }
    return '__other__';
  }

  constructor() {
    const registers = [this.registry];
    collectDefaultMetrics({ register: this.registry });
    this.evaluations = new Counter({ name: 'ep_rule_evaluations_total', help: 'Windows stepped through a rule state machine (empty windows included), by outcome: ok | conflict | fenced | error.', labelNames: ['outcome'], registers });
    this.evaluationLag = new Histogram({ name: 'ep_rule_evaluation_lag_seconds', help: 'Windows with data: wall time from the window end (basis window_end: includes the processor and the grace) or from the moment the evaluation watermark closed it (basis watermark: the engine alone) to its evaluation.', labelNames: ['basis'], buckets: [0.01, 0.05, 0.1, 0.5, 1, 2, 5, 10, 15, 30, 60, 120, 300, 900], registers });
    this.transitions = new Counter({ name: 'ep_rule_transitions_total', help: 'Alert transitions written (new rows of alert_transitions), by type.', labelNames: ['type'], registers });
    this.suppressed = new Counter({ name: 'ep_rule_suppressed_total', help: 'Windows the state machine ignored (duplicate: replayed / already evaluated) or FIRINGs held (cooldown).', labelNames: ['reason'], registers });
    this.lateUpdates = new Counter({ name: 'ep_rule_late_updates_total', help: 'aggregates.out records for a window already evaluated: not re-evaluated.', registers });
    this.records = new Counter({ name: 'ep_rule_records_total', help: 'aggregates.out records read, by outcome: added | replaced | stale | late | full | undecodable.', labelNames: ['outcome'], registers });
    this.openWindows = new Gauge({ name: 'ep_rule_open_windows', help: 'Tenant windows being assembled (not closed yet).', registers });
    this.rulesLoaded = new Gauge({ name: 'ep_rule_rules_loaded', help: 'Enabled rules being evaluated.', registers });
    this.evalWatermark = new Gauge({ name: 'ep_rule_eval_watermark_ms', help: 'The evaluation watermark (min over aggregates.out partitions of watermark_ms).', registers });
    this.reloads = new Counter({ name: 'ep_rule_reloads_total', help: 'Rule (re)loads, by source: start | config_changed | full.', labelNames: ['source'], registers });
    // Step 6c: no leader any more. Kept until the Stage 7 close-out for the old dashboards: 1 when this instance owns at
    // least one aggregates.out partition.
    this.isLeader = new Gauge({ name: 'ep_rule_engine_is_leader', help: 'DEPRECATED (step 6c, removed at the Stage 7 close-out): 1 when this instance owns at least one aggregates.out partition. Use ep_rule_engine_assigned_partitions.', registers });
    this.assignedPartitions = new Gauge({ name: 'ep_rule_engine_assigned_partitions', help: 'aggregates.out partitions this instance owns (step 6c: it evaluates the rules of their tenants).', registers });
    this.fencedWrites = new Counter({ name: 'ep_rule_engine_fenced_writes_total', help: 'Write transactions rolled back because another instance had claimed one of the partitions (a zombie owner after a rebalance; step 6c).', registers });
    this.claims = new Counter({ name: 'ep_rule_engine_partition_claims_total', help: 'aggregates.out partitions claimed on assignment (generation + 1 in rule_engine_owners).', registers });
    this.misplaced = new Counter({ name: 'ep_rule_engine_misplaced_records_total', help: 'aggregates.out records not on their tenant\'s partition (written before tenant partitioning, step 6c): must be 0 before running more than one instance.', registers });
    this.ticks = new Counter({ name: 'ep_rule_ticks_total', help: 'Evaluation ticks, by trigger: batch | timer | reload.', labelNames: ['trigger'], registers });
    this.gapSkipped = new Counter({ name: 'ep_rule_gap_skipped_windows_total', help: 'Windows not evaluated because a rule was more than RULE_MAX_GAP_WINDOWS behind.', registers });
    this.actions = new Counter({ name: 'ep_rule_actions_total', help: 'Action rows written with their transition (S5-F8), by status: pending (enqueued to actions.pending) | suppressed (over the tenant action rate) | storm (summary).', labelNames: ['status'], registers });
    // tenant_class: hot = the window had more than one partial (a salted tenant, or KAFKA_KEY_MODE=event); normal = one
    this.partialsPerWindow = new Histogram({ name: 'ep_agg_partials_per_window', help: 'Partials (one per events.raw source partition) merged into each retired tenant window, by tenant_class (hot: more than one).', labelNames: ['tenant_class'], buckets: [1, 2, 4, 8, 16, 32, 64], registers });
    this.mergeLag = new Histogram({ name: 'ep_agg_merge_lag_seconds', help: 'Retired tenant windows: time between the first and the last of their partials becoming final (emitted_at of each partial\'s first is_final version), by tenant_class.', labelNames: ['tenant_class'], buckets: [0, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60], registers });
    this.actionsSuppressed = new Counter({ name: 'ep_rule_actions_suppressed_total', help: 'Actions suppressed by the per-tenant action rate (alert storm), by tenant (folded past 500) and reason.', labelNames: ['tenant', 'reason'], registers });
    this.mirrorRefreshes = new Counter({ name: 'ep_rule_redis_mirror_refreshes_total', help: 'Full copies of the alert states from Postgres to the Redis mirror (start + every RULE_MIRROR_REFRESH_MS).', registers });
    this.mirrorErrors = new Counter({ name: 'ep_rule_redis_mirror_errors_total', help: 'Failed writes of the Redis mirror (ephemeral; Postgres is authoritative).', registers });
  }
}
