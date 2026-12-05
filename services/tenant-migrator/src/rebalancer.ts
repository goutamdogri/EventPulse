// The rebalancer (Stage 6, step 9, S6-F9): executes rebalance plans (packages/shard-router RebalanceStore).
//
// One leader among the tenant-migrators (directory lease 'rebalancer'); every REBALANCE_TICK_MS it looks at each
// RUNNING plan:
//
//   prepare   drain_shard: the shard is marked draining (a directory change: the ring of every router excludes it
//             for new tenants from the next map epoch); add_shard changes nothing yet (the new shard is in no
//             router's ring until the plan is DONE: only the plan's migrations put tenants on it)
//   release   planProgress(): migrations in creation order, batches of batch_size, at most max_parallel moving.
//             Before the first migration of a batch: the guard rails (PromQL, value <= max). One over its bound ->
//             the plan is PAUSED (paused_reason guard:<name>), nothing more released; the ones moving finish.
//             The workers (worker.ts, every tenant-migrator) claim released migrations like any other.
//   finish    every migration moved (past its directory flip) or ABORTED: drain_shard first takes along tenants
//             placed on the shard after the plan was computed (topUp); then add_shard: the shard becomes active
//             (new tenants are placed on it by the ring); drain_shard: retired when no tenant is placed on it any
//             more (else the plan ends DONE with totals.retired = false). The plan is DONE with its totals.
//
// Interruption: the plan and every migration live in the directory. A killed leader's lease expires and another
// tenant-migrator (or the same one restarted) continues the RUNNING plan; the killed worker's migrations are claimed
// again when their leases expire (step 6a recovery). Nothing to do by hand; `resume` is for a PAUSED plan.
import type { DirectoryStore, Migration, RebalancePlan, RebalanceStore } from '@eventpulse/shard-router';
import { LeaderLease, isMoved, planProgress } from '@eventpulse/shard-router';
import type { GuardRail, RebalanceConfig } from './config.js';
import type { MigratorMetrics } from './metrics.js';

export interface GuardResult {
  name: string;
  value: number | null;
  max: number;
  ok: boolean;
  error?: string;
}

/** Evaluates guard rails (instant queries). A query answering nothing passes (no traffic, no metric). */
export class GuardChecker {
  constructor(private readonly prometheusUrl: string, private readonly fetchFn: typeof fetch = fetch) {}

  async check(g: GuardRail): Promise<GuardResult> {
    try {
      const u = new URL('/api/v1/query', this.prometheusUrl);
      u.searchParams.set('query', g.query);
      const r = await this.fetchFn(u, { signal: AbortSignal.timeout(5_000) });
      if (!r.ok) throw new Error(`prometheus ${r.status}`);
      const body = (await r.json()) as { status: string; error?: string; data?: { resultType: string; result: { value: [number, string] }[] | [number, string] } };
      if (body.status !== 'success') throw new Error(`prometheus: ${body.error ?? body.status}`);
      const res = body.data!.result;
      const values = body.data!.resultType === 'scalar' ? [Number((res as [number, string])[1])] : (res as { value: [number, string] }[]).map((x) => Number(x.value[1]));
      const finite = values.filter((v) => Number.isFinite(v));
      const value = finite.length ? Math.max(...finite) : null;
      return { name: g.name, value, max: g.max, ok: value === null || value <= g.max };
    } catch (e) {
      return { name: g.name, value: null, max: g.max, ok: false, error: (e as Error).message };
    }
  }
}

export interface RebalancerDescribe {
  enabled: boolean;
  leader: boolean;
  last_tick: string | null;
  last_error: string | null;
  last_guards: GuardResult[];
  guards: GuardRail[];
}

export class Rebalancer {
  private readonly lease: LeaderLease;
  private readonly guards: GuardChecker;
  private timer?: NodeJS.Timeout;
  private running: Promise<void> | null = null;
  private stopped = false;
  private leader = false;
  private lastTick: string | null = null;
  private lastError: string | null = null;
  private lastGuards: GuardResult[] = [];
  /** migrations already counted in ep_rebalance_rows_moved_total / tenant durations (seeded at the first look) */
  private readonly counted = new Set<string>();
  private readonly seeded = new Set<string>();

  constructor(
    private readonly cfg: RebalanceConfig,
    private readonly plans: RebalanceStore,
    private readonly directory: DirectoryStore,
    owner: string,
    private readonly metrics: MigratorMetrics,
    private readonly log: (l: string) => void = () => undefined,
    fetchFn: typeof fetch = fetch,
  ) {
    this.lease = new LeaderLease(directory, 'rebalancer', owner, cfg.leaseMs);
    this.guards = new GuardChecker(cfg.prometheusUrl, fetchFn);
  }

  start(): void {
    if (this.timer || !this.cfg.enabled) return;
    this.timer = setInterval(() => void this.tick(), this.cfg.tickMs);
    this.timer.unref?.();
    void this.tick();
  }

  async stop(): Promise<void> {
    this.stopped = true;
    clearInterval(this.timer);
    await this.running;
    if (this.leader) await this.lease.release().catch(() => undefined);
  }

  describe(): RebalancerDescribe {
    return { enabled: this.cfg.enabled, leader: this.leader, last_tick: this.lastTick, last_error: this.lastError, last_guards: this.lastGuards, guards: this.cfg.guards };
  }

  /** One pass (concurrent calls share it). Public for tests. */
  tick(): Promise<void> {
    if (this.running || this.stopped) return this.running ?? Promise.resolve();
    this.running = (async () => {
      try {
        const l = await this.lease.acquire();
        this.leader = l.held;
        this.metrics.rebalancerLeader.set(l.held ? 1 : 0);
        if (!l.held) return;
        for (const p of await this.plans.list({ states: ['RUNNING', 'PAUSED'] })) {
          if (this.stopped) return;
          await this.step(p);
        }
        this.lastError = null;
      } catch (e) {
        this.lastError = (e as Error).message;
        this.log(`[rebalancer] tick failed: ${this.lastError}`);
      } finally {
        this.lastTick = new Date().toISOString();
        this.running = null;
      }
    })();
    return this.running;
  }

  /** Check every guard rail; the first one over its bound (or failing, with guardOnError=pause) is returned. */
  async checkGuards(): Promise<GuardResult | null> {
    const results = await Promise.all(this.cfg.guards.map((g) => this.guards.check(g)));
    this.lastGuards = results;
    for (const r of results) this.metrics.guardValue.labels(r.name).set(r.value ?? Number.NaN);
    return results.find((r) => !r.ok && (r.error === undefined || this.cfg.guardOnError === 'pause')) ?? null;
  }

  private exportState(p: RebalancePlan, counts: Record<string, number>): void {
    for (const s of ['queued', 'moving', 'moved', 'aborted']) this.metrics.rebalanceTenants.labels(p.planId, s).set(counts[s] ?? 0);
    this.metrics.rebalancePaused.reset();
    if (p.state === 'PAUSED') this.metrics.rebalancePaused.labels(p.planId, p.pausedReason ?? 'operator').set(1);
  }

  /** Moved migrations' rows and per-tenant durations, each counted once (those moved before this leader: not counted). */
  private account(p: RebalancePlan, ms: Migration[]): void {
    const first = !this.seeded.has(p.planId);
    this.seeded.add(p.planId);
    for (const m of ms) {
      if (!isMoved(m) || this.counted.has(m.migrationId)) continue;
      this.counted.add(m.migrationId);
      if (first) continue;
      this.metrics.rebalanceRows.inc(Number(m.progress.rows_copied ?? 0) + Number(m.progress.applied ?? 0));
      const rel = Date.parse(m.progress.released_at ?? '');
      const flip = Date.parse(m.progress.flipped_at ?? '');
      if (Number.isFinite(rel) && Number.isFinite(flip)) this.metrics.rebalanceDuration.labels('tenant').observe(Math.max(0, flip - rel) / 1000);
    }
  }

  private async step(p: RebalancePlan): Promise<void> {
    const ms = await this.plans.migrationsOf(p.planId);
    this.account(p, ms);
    const prog = planProgress(ms, p.batchSize, p.maxParallel);
    this.exportState(p, prog.counts);
    if (p.state !== 'RUNNING') return;

    // prepare: a drained shard takes no new tenant from now on
    if (p.kind === 'drain_shard' && !p.totals.prepared_at) {
      const s = (await this.directory.shards()).find((x) => x.shardId === p.shardId);
      if (s && s.state === 'active') await this.directory.updateShard(p.shardId!, { state: 'draining' }, `rebalancer:${p.planId}`);
      await this.plans.mergeTotals(p.planId, { prepared_at: new Date().toISOString() });
      this.log(`[rebalancer] ${p.planId}: ${p.shardId} draining`);
    }

    if (prog.finished) return this.finish(p, ms);
    if (prog.release.length === 0) return;
    if (prog.batchBoundary) {
      const bad = await this.checkGuards();
      if (bad) {
        const reason = `guard:${bad.name}`;
        await this.plans.setState(p.planId, ['RUNNING'], 'PAUSED', { pausedReason: reason, totals: { last_pause: { reason, value: bad.value, max: bad.max, error: bad.error ?? null, at: new Date().toISOString(), batch: prog.batch } } });
        this.metrics.rebalancePaused.labels(p.planId, reason).set(1);
        this.log(`[rebalancer] ${p.planId}: PAUSED before batch ${prog.batch + 1}/${prog.batches}: ${bad.name} = ${bad.value ?? bad.error} (max ${bad.max})`);
        return;
      }
    }
    const n = await this.plans.release(p.planId, prog.release);
    if (n > 0) this.log(`[rebalancer] ${p.planId}: batch ${prog.batch + 1}/${prog.batches}: released ${n} (${prog.counts.moving + n} moving, ${prog.counts.moved} moved, ${prog.counts.queued - n} queued)`);
    await this.plans.mergeTotals(p.planId, { batch: prog.batch + 1, batches: prog.batches });
  }

  private async finish(p: RebalancePlan, ms: Migration[]): Promise<void> {
    if (p.kind === 'drain_shard') {
      const added = await this.plans.topUp(p.planId, `rebalancer:${p.planId}`);
      if (added > 0) {
        this.log(`[rebalancer] ${p.planId}: ${added} tenant(s) placed on ${p.shardId} after the plan: added to it`);
        return;
      }
    }
    const moved = ms.filter(isMoved);
    const aborted = ms.filter((m) => m.state === 'ABORTED');
    const totals: Record<string, unknown> = {
      moved: moved.length,
      aborted: aborted.length,
      rows_moved: moved.reduce((a, m) => a + Number(m.progress.rows_copied ?? 0) + Number(m.progress.applied ?? 0), 0),
    };
    const operator = `rebalancer:${p.planId}`;
    if (p.kind === 'add_shard') {
      const s = (await this.directory.shards()).find((x) => x.shardId === p.shardId);
      if (s && s.state === 'spare') await this.directory.updateShard(p.shardId!, { state: 'active' }, operator);
      totals.shard_state = 'active';
    } else if (p.kind === 'drain_shard') {
      const left = (await this.directory.counts())[p.shardId!];
      const remaining = (left?.active ?? 0) + (left?.migrating ?? 0);
      if (remaining === 0) {
        await this.directory.updateShard(p.shardId!, { state: 'retired' }, operator);
        totals.shard_state = 'retired';
        totals.retired = true;
      } else {
        totals.retired = false;
        totals.remaining_on_shard = remaining;
      }
    }
    const done = await this.plans.setState(p.planId, ['RUNNING'], 'DONE', { totals });
    if (!done) return; // paused or aborted in between: looked at again next tick
    if (done.startedAt && done.finishedAt) this.metrics.rebalanceDuration.labels('plan').observe((done.finishedAt.getTime() - done.startedAt.getTime()) / 1000);
    this.log(`[rebalancer] ${p.planId} DONE: ${JSON.stringify(totals)}`);
  }
}
