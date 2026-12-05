// Replication heartbeat and the application-side replica lag probe (Stage 6, step 2a, S6-F2).
//
//   HeartbeatWriter    on the primary, every intervalMs: UPDATE replication_heartbeat SET ts = now() (one row, id 1;
//                      db/migrations/0019). Several writers are harmless: the last write wins.
//   ReplicaLagProbe    on the replica, every intervalMs: now() - ts of that row = how stale the replica is. An UPPER
//                      bound (it includes up to one heartbeat interval), and it keeps meaning something when nothing
//                      else is written, unlike pg_last_xact_replay_timestamp(). This is the number the read router
//                      (step 2b) compares with REPLICA_MAX_LAG_MS, independent of Prometheus.
//
// Metrics (label service):
//   ep_pg_replica_observed_lag_seconds{service}   last probe result (staleness, seconds)
//   ep_pg_replica_probe_up{service}               1 = the last probe succeeded and the node is in recovery
//   ep_pg_replica_probe_errors_total{service,reason}   reason = error | not_replica | no_heartbeat
//   ep_pg_heartbeat_writes_total{service,result}  result = ok | error

import { Counter, Gauge } from '@prometheus-io/client';
import type { Registry } from '@prometheus-io/client';
import type { Pool } from 'pg';

export const HEARTBEAT_UPDATE_SQL = 'UPDATE replication_heartbeat SET ts = now(), writer = $1 WHERE id = 1';
export const HEARTBEAT_READ_SQL =
  'SELECT extract(epoch FROM (now() - ts))::float8 AS age, pg_is_in_recovery() AS in_recovery FROM replication_heartbeat WHERE id = 1';

export class LagMetrics {
  readonly observedLag: Gauge<'service'>;
  readonly probeUp: Gauge<'service'>;
  readonly probeErrors: Counter<'service' | 'reason'>;
  readonly heartbeats: Counter<'service' | 'result'>;

  constructor(registry: Registry) {
    const registers = [registry];
    this.observedLag = new Gauge({ name: 'ep_pg_replica_observed_lag_seconds', help: 'Replica staleness seen by this service: now() - the replicated heartbeat (upper bound, includes one heartbeat interval).', labelNames: ['service'], registers });
    this.probeUp = new Gauge({ name: 'ep_pg_replica_probe_up', help: '1 when the last replica lag probe succeeded against a node in recovery.', labelNames: ['service'], registers });
    this.probeErrors = new Counter({ name: 'ep_pg_replica_probe_errors_total', help: 'Failed replica lag probes: error (query failed), not_replica (the node is a primary: failover?), no_heartbeat (row missing).', labelNames: ['service', 'reason'], registers });
    this.heartbeats = new Counter({ name: 'ep_pg_heartbeat_writes_total', help: 'Replication heartbeat writes on the primary, by result.', labelNames: ['service', 'result'], registers });
  }
}

/** Periodic timer that swallows (and counts) failures; never overlaps itself. */
abstract class Ticker {
  private timer?: NodeJS.Timeout;
  private running = false;
  constructor(protected readonly intervalMs: number) {}
  start(): void {
    if (this.timer || this.intervalMs <= 0) return;
    void this.tick();
    this.timer = setInterval(() => void this.tick(), this.intervalMs);
    this.timer.unref?.();
  }
  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = undefined;
  }
  private async tick(): Promise<void> {
    if (this.running) return;
    this.running = true;
    try {
      await this.once();
    } finally {
      this.running = false;
    }
  }
  abstract once(): Promise<void>;
}

export class HeartbeatWriter extends Ticker {
  lastOkAt: number | null = null;
  lastError: string | null = null;
  constructor(private readonly pool: Pool, private readonly service: string, intervalMs: number, private readonly metrics?: LagMetrics) {
    super(intervalMs);
  }
  async once(): Promise<void> {
    try {
      await this.pool.query(HEARTBEAT_UPDATE_SQL, [this.service]);
      this.lastOkAt = Date.now();
      this.lastError = null;
      this.metrics?.heartbeats.inc({ service: this.service, result: 'ok' });
    } catch (e) {
      this.lastError = (e as Error).message;
      this.metrics?.heartbeats.inc({ service: this.service, result: 'error' });
    }
  }
}

export interface LagReading {
  /** Seconds of staleness (now() - heartbeat ts on the replica); null until the first good probe. */
  lagS: number | null;
  ok: boolean;
  /** Date.now() of the last probe (good or bad). */
  at: number | null;
  error: string | null;
}

export class ReplicaLagProbe extends Ticker {
  private reading: LagReading = { lagS: null, ok: false, at: null, error: null };
  constructor(private readonly replicaPool: Pool, private readonly service: string, intervalMs: number, private readonly metrics?: LagMetrics) {
    super(intervalMs);
  }

  get current(): LagReading {
    return this.reading;
  }

  /** The reading if it is fresh (taken within maxAgeMs), else a failed one: a probe that stopped is not "no lag". */
  fresh(maxAgeMs: number, now = Date.now()): LagReading {
    const r = this.reading;
    if (r.at === null || now - r.at > maxAgeMs) return { ...r, ok: false, error: r.error ?? 'probe reading stale' };
    return r;
  }

  async once(): Promise<void> {
    const at = Date.now();
    try {
      const r = await this.replicaPool.query(HEARTBEAT_READ_SQL);
      if (r.rowCount === 0) return this.fail(at, 'no_heartbeat', 'replication_heartbeat row missing');
      const row = r.rows[0] as { age: number; in_recovery: boolean };
      if (!row.in_recovery) return this.fail(at, 'not_replica', 'the replica URL reaches a primary');
      const lagS = Math.max(0, Number(row.age));
      this.reading = { lagS, ok: true, at, error: null };
      this.metrics?.observedLag.set({ service: this.service }, lagS);
      this.metrics?.probeUp.set({ service: this.service }, 1);
    } catch (e) {
      this.fail(at, 'error', (e as Error).message);
    }
  }

  private fail(at: number, reason: 'error' | 'not_replica' | 'no_heartbeat', msg: string): void {
    this.reading = { lagS: this.reading.lagS, ok: false, at, error: msg };
    this.metrics?.probeErrors.inc({ service: this.service, reason });
    this.metrics?.probeUp.set({ service: this.service }, 0);
  }
}
