// Relay metrics. Stage 6 (step 5c): one process relays several databases (the directory and every shard), so every
// series carries `db` (directory, s1, s2, ...; "core" in the single-database mode).
import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from '@prometheus-io/client';
import type { PublishedRow, RelayObserver } from '@eventpulse/outbox';
import { newRegistry } from '@eventpulse/metrics';

export class RelayMetrics {
  readonly registry = newRegistry(); // OpenMetrics: exemplars (Stage 7 step 2b)
  readonly unpublished: Gauge<string>;
  readonly oldestAge: Gauge<string>;
  readonly sources: Gauge<string>;
  private readonly publishedTotal: Counter<string>;
  private readonly republishedTotal: Counter<string>;
  private readonly latency: Histogram<string>;
  private readonly isLeader: Gauge<string>;
  private readonly cycleFailures: Counter<string>;
  private readonly retentionDeleted: Counter<string>;

  constructor() {
    collectDefaultMetrics({ register: this.registry });
    const registers = [this.registry];
    this.unpublished = new Gauge({ name: 'ep_outbox_unpublished', help: 'Outbox rows not published yet (count on the partial index, polled every OUTBOX_GAUGE_POLL_MS), per database.', labelNames: ['db'], registers });
    this.oldestAge = new Gauge({ name: 'ep_outbox_oldest_unpublished_age_seconds', help: 'Age of the oldest unpublished outbox row (0 when none), per database. Rising = that relay is stuck or Kafka is down.', labelNames: ['db'], registers });
    this.sources = new Gauge({ name: 'ep_outbox_relay_sources', help: 'Databases this relay process relays (the directory and every shard of the map).', registers });
    this.publishedTotal = new Counter({ name: 'ep_outbox_published_total', help: 'Outbox rows published (acked by Kafka and marked), by database and topic.', labelNames: ['db', 'topic'], registers });
    this.republishedTotal = new Counter({
      name: 'ep_outbox_republished_total',
      help: 'Rows published with attempts > 1 (an earlier attempt crashed, failed or timed out): an upper bound on duplicates sent.',
      labelNames: ['db', 'topic'],
      registers,
    });
    this.latency = new Histogram({
      name: 'ep_outbox_publish_latency_seconds',
      help: 'Outbox row created_at (commit side) -> published_at, per database.',
      labelNames: ['db'],
      buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300],
      registers,
    });
    this.isLeader = new Gauge({ name: 'ep_outbox_relay_is_leader', help: '1 if this relay is the active one for the database (holds its advisory lock, or RELAY_MODE=multi).', labelNames: ['db'], registers });
    this.cycleFailures = new Counter({ name: 'ep_outbox_relay_cycle_failures_total', help: 'Relay cycles that failed (Kafka or Postgres error) and were rolled back, per database.', labelNames: ['db'], registers });
    this.retentionDeleted = new Counter({ name: 'ep_outbox_retention_deleted_total', help: 'Published rows deleted by retention, per database.', labelNames: ['db'], registers });
  }

  /** The observer of one database's relay. */
  for(db: string): RelayObserver {
    return {
      published: (rows: PublishedRow[], publishedAt: Date) => {
        for (const r of rows) {
          this.publishedTotal.labels(db, r.topic).inc();
          if (r.attempts > 1) this.republishedTotal.labels(db, r.topic).inc();
          this.latency.labels(db).observe(Math.max(0, (publishedAt.getTime() - new Date(r.createdAt).getTime()) / 1000));
        }
      },
      cycleFailed: () => this.cycleFailures.labels(db).inc(),
      leadership: (isLeader: boolean) => this.isLeader.labels(db).set(isLeader ? 1 : 0),
      retention: (deleted: number) => this.retentionDeleted.labels(db).inc(deleted),
    };
  }

  /** A source went away (its shard left the map): its series stop. */
  forget(db: string) {
    for (const g of [this.unpublished, this.oldestAge, this.isLeader]) g.remove(db);
  }
}
