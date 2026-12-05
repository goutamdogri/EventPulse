// The databases one relay process relays (Stage 6, step 5c, S6-F5).
//
//   RELAY_SOURCES=directory (default when the directory is known): pg-directory (its config.changed kind=shard_map |
//     ring) and every shard of the map (state active, draining or spare: a spare can receive rows during a move); each
//     gets its own PollingRelay with its own session pool and advisory lock ON THAT DATABASE, so two relay processes
//     elect one leader per database, and a shard whose Postgres is down stops only its own relay.
//   RELAY_SOURCES=single: DATABASE_URL only (the Stage 3-5 behaviour; tests that relay one database).
//
// The map is followed by polling the directory epoch (SHARD_MAP_POLL_MS): a shard registered later gets a relay
// without a restart, a retired one loses it. The relay is a Kafka producer only, so it polls rather than consuming
// config.changed (a few seconds to start relaying a new shard is fine: a new shard has no rows before its tenants).
import type { Pool } from 'pg';
import { createPool, deriveSessionUrl, withCredentials } from '@eventpulse/pg';
import type { PgPoolMetrics } from '@eventpulse/pg';
import { PollingRelay } from '@eventpulse/outbox';
import type { RelayFaults, RelayOptions, RelayProducer } from '@eventpulse/outbox';
import type { RelayMetrics } from './metrics.js';

export interface SourceSpec {
  db: string;
  url: string;
  sessionUrl: string;
}

export interface Source extends SourceSpec {
  pool: Pool;
  sessionPool: Pool;
  relay: PollingRelay;
  backlog: { unpublished: number; oldestAgeS: number | null } | null;
}

export class RelaySources {
  readonly sources = new Map<string, Source>();
  private running = false;

  constructor(
    private readonly o: {
      producer: RelayProducer;
      options: RelayOptions;
      faults: RelayFaults;
      metrics: RelayMetrics;
      pgMetrics: PgPoolMetrics;
      log: (line: string) => void;
    },
  ) {}

  /** Make the running set equal to `specs`: start the new ones, stop the ones that left. */
  async reconcile(specs: SourceSpec[]): Promise<void> {
    const want = new Map(specs.map((s) => [s.db, s]));
    for (const [db, s] of this.sources) {
      const w = want.get(db);
      if (w && w.url === s.url) continue;
      this.sources.delete(db);
      this.o.log(`[relay] ${db}: stopped (${w ? 'its DSN changed' : 'it left the shard map'})`);
      await s.relay.stop().catch(() => undefined);
      await Promise.all([s.pool.end().catch(() => undefined), s.sessionPool.end().catch(() => undefined)]);
      this.o.metrics.forget(db);
    }
    for (const [db, w] of want) {
      if (this.sources.has(db)) continue;
      const pool = this.o.pgMetrics.track(`outbox-relay:${db}`, createPool({ url: w.url, name: `outbox-relay:${db}`, max: 3, onIdleError: () => undefined }));
      const sessionPool = this.o.pgMetrics.track(`outbox-relay:${db}:session`, createPool({ url: w.sessionUrl, name: `outbox-relay:${db}`, kind: 'session', max: 2, onIdleError: () => undefined }));
      const relay = new PollingRelay(pool, this.o.producer, this.o.options, this.o.faults, this.o.metrics.for(db), (l) => this.o.log(`[relay ${db}] ${l}`), sessionPool);
      const s: Source = { ...w, pool, sessionPool, relay, backlog: null };
      this.sources.set(db, s);
      this.o.metrics.for(db).leadership?.(relay.isLeader);
      if (this.running) relay.start();
      this.o.log(`[relay] ${db}: relaying`);
    }
    this.o.metrics.sources.set(this.sources.size);
  }

  start(): void {
    this.running = true;
    for (const s of this.sources.values()) s.relay.start();
  }

  async stop(): Promise<void> {
    this.running = false;
    await Promise.all([...this.sources.values()].map((s) => s.relay.stop().catch(() => undefined)));
    await Promise.all([...this.sources.values()].flatMap((s) => [s.pool.end().catch(() => undefined), s.sessionPool.end().catch(() => undefined)]));
  }

  async pollBacklogs(): Promise<void> {
    await Promise.all(
      [...this.sources.values()].map(async (s) => {
        try {
          s.backlog = await s.relay.backlog();
          this.o.metrics.unpublished.labels(s.db).set(s.backlog.unpublished);
          this.o.metrics.oldestAge.labels(s.db).set(s.backlog.oldestAgeS ?? 0);
        } catch {
          /* that database is down: keep its last values */
        }
      }),
    );
  }
}

/** Source specs of the directory and every non-retired shard (DSNs completed with this process's credentials). */
export function specsFromMap(directoryUrl: string, shards: { shardId: string; dsnTxn: string; dsnSession: string; state: string }[], credentialsFrom: string): SourceSpec[] {
  return [
    { db: 'directory', url: directoryUrl, sessionUrl: deriveSessionUrl(directoryUrl) },
    ...shards.filter((s) => s.state !== 'retired').map((s) => ({ db: s.shardId, url: withCredentials(s.dsnTxn, credentialsFrom), sessionUrl: withCredentials(s.dsnSession, credentialsFrom) })),
  ];
}
