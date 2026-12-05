// The migration worker (Stage 6, steps 6a-6b, S6-F6): MIGRATOR_CONCURRENCY slots, each claiming one migration at a time
// with a lease, heartbeating it (every third of the lease), running its state handlers, releasing it.
//
// A lost lease (the heartbeat or any guarded write finds a newer token: another worker took over after a pause, or an
// operator aborted) stops the slot's work at once; it never retries a lost migration on its own.
import type { Pool } from 'pg';
import type { FaultInjector } from '@eventpulse/fault-injector';
import { LeaseLostError } from '@eventpulse/shard-router';
import type { Migration, MigrationStore, ShardRouter } from '@eventpulse/shard-router';
import type { MigratorConfig } from './config.js';
import { cleanup, cutover, verifying } from './cutover.js';
import { Stopped, aborting, copying, dualWrite, planned } from './handlers.js';
import type { Ctx } from './handlers.js';
import type { MigratorMetrics } from './metrics.js';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export class Worker {
  private stopping = false;
  private readonly loops: Promise<void>[] = [];
  /** migration id -> what a slot is doing (/debug/stats) */
  readonly running = new Map<string, { tenant: string; state: string; since: string; token: number }>();

  constructor(
    private readonly cfg: MigratorConfig,
    private readonly store: MigrationStore,
    private readonly router: ShardRouter,
    private readonly faults: FaultInjector,
    private readonly metrics: MigratorMetrics,
    private readonly log: (line: string) => void,
  ) {}

  start(): void {
    for (let i = 0; i < this.cfg.concurrency; i++) this.loops.push(this.loop(i));
  }

  async stop(): Promise<void> {
    this.stopping = true;
    await Promise.all(this.loops);
  }

  private async claimNext(): Promise<Migration | null> {
    if (this.cfg.only.length === 0) return this.store.claim(this.cfg.migratorId, this.cfg.leaseMs);
    for (const id of this.cfg.only) {
      const m = await this.store.claim(this.cfg.migratorId, this.cfg.leaseMs, id);
      if (m) return m;
    }
    return null;
  }

  private async loop(slot: number): Promise<void> {
    while (!this.stopping) {
      let m: Migration | null = null;
      try {
        m = await this.claimNext();
      } catch (e) {
        this.log(`[migrator] slot ${slot}: claim failed: ${(e as Error).message}`);
      }
      if (!m) {
        await sleep(this.cfg.pollMs);
        continue;
      }
      await this.run(m);
    }
  }

  private pool(shardId: string): Pool {
    return this.router.pool(shardId, 'txn');
  }

  /** One claimed migration, until it is final, waits for its cleanup, the lease is lost or the process stops. */
  async run(claimed: Migration): Promise<void> {
    let lost = false;
    const token = claimed.leaseToken;
    const id = claimed.migrationId;
    const hb = setInterval(() => {
      this.store.heartbeat(id, token, this.cfg.leaseMs).catch((e: unknown) => {
        if (e instanceof LeaseLostError) lost = true;
      });
    }, Math.max(50, Math.floor(this.cfg.leaseMs / 3)));
    const ctx: Ctx = {
      m: claimed,
      token,
      store: this.store,
      source: this.pool(claimed.sourceShard),
      target: this.pool(claimed.targetShard),
      cfg: this.cfg,
      faults: this.faults,
      metrics: this.metrics,
      log: this.log,
      operator: this.cfg.migratorId,
      check: () => {
        if (lost) throw new Stopped('lease lost');
        if (this.stopping) throw new Stopped('stopping');
      },
    };
    this.log(`[migrator] claimed ${id} (${claimed.tenantId} ${claimed.sourceShard} -> ${claimed.targetShard}, ${claimed.state}, token ${token})`);
    let release = true;
    try {
      for (;;) {
        ctx.check();
        const m = ctx.m;
        this.running.set(id, { tenant: m.tenantId, state: m.state, since: new Date().toISOString(), token });
        this.metrics.setState(id, m.tenantId, m.state);
        if (m.state === 'PLANNED') ctx.m = await planned(ctx);
        else if (m.state === 'COPYING') ctx.m = await copying(ctx);
        else if (m.state === 'DUAL_WRITE') ctx.m = await dualWrite(ctx); // with MIGRATION_HOLD_AT=DUAL_WRITE: until stopped
        else if (m.state === 'VERIFYING') ctx.m = await verifying(ctx);
        else if (m.state === 'CUTOVER') ctx.m = await cutover(ctx);
        else if (m.state === 'CLEANUP') {
          const next = await cleanup(ctx);
          if (!next) {
            this.log(`[migrator] ${id}: cleanup of ${m.sourceShard} after ${m.cleanupAfter?.toISOString()} (lease given back until then)`);
            release = false; // snoozed: the lease stays parked until cleanup_after
            return;
          }
          ctx.m = next;
        } else if (m.state === 'ABORTING') ctx.m = await aborting(ctx);
        else {
          // DONE / ABORTED
          this.metrics.setState(id, m.tenantId, m.state);
          release = false;
          return;
        }
      }
    } catch (e) {
      if (e instanceof LeaseLostError || (e instanceof Stopped && e.message === 'lease lost')) {
        this.metrics.leaseLost.inc();
        this.log(`[migrator] ${id}: lease lost (token ${token}): stopped`);
        release = false;
      } else if (e instanceof Stopped) {
        this.log(`[migrator] ${id}: stopping, lease released`);
      } else {
        this.metrics.handlerErrors.labels(ctx.m.state).inc();
        this.log(`[migrator] ${id} (${ctx.m.state}) failed: ${(e as Error).message}; retried in ${this.cfg.retryMs} ms`);
        await this.store.fail(id, token, (e as Error).message, this.cfg.retryMs).catch(() => undefined);
        release = false;
      }
    } finally {
      clearInterval(hb);
      this.running.delete(id);
      if (release) await this.store.release(id, token).catch(() => undefined);
    }
  }
}
