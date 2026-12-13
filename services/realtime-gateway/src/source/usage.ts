// The usage poller (plan step 10.2): once per second, the daily usage counters of every tenant that has a `usage`
// subscriber on this instance, into the UsageStore. Bounded: one pipeline of one HMGET per subscribed tenant per second,
// nothing for tenants nobody watches. A poll still running when the next is due is skipped (never two at once).
//
// Redis down: every subscribed tenant gets a null sample for that second (state/usage-store.ts); the poll never
// throws and never touches the readiness of the gateway (the usage channel is a demo and operator view, not data).

import { usageDay, usageKey } from '@eventpulse/ratelimit';
import type { UsageRead, UsageStore } from '../state/usage-store.js';

/** The part of an ioredis client the poller uses. */
export interface UsageRedis {
  pipeline(): { hmget(key: string, ...fields: string[]): unknown; exec(): Promise<[Error | null, unknown][] | null> };
}

export interface UsagePollerOptions {
  intervalMs?: number;
  clock?: () => number;
  /** one poll done: tenants read, and whether Redis answered */
  onPoll?(tenants: number, ok: boolean, seconds: number): void;
  /** closes the Redis client on stop */
  close?(): Promise<void>;
}

const num = (v: unknown) => {
  const n = Number(v ?? 0);
  return Number.isFinite(n) ? n : 0;
};

export class UsagePoller {
  /** Nothing to warm up: a usage subscriber's first seconds come from the next polls. */
  readonly warmedUp = true;
  private timer: NodeJS.Timeout | null = null;
  private polls = { ok: 0, error: 0 };
  private running: Promise<void> | null = null;
  private readonly clock: () => number;

  constructor(
    private readonly redis: UsageRedis,
    private readonly store: UsageStore,
    /** tenants with a usage subscriber on this instance (attached or detached for resume) */
    private readonly tenants: () => Iterable<string>,
    private readonly o: UsagePollerOptions = {},
  ) {
    this.clock = o.clock ?? Date.now;
  }

  async start(): Promise<void> {
    if (this.timer) return;
    this.timer = setInterval(() => {
      if (!this.running) this.running = this.poll().finally(() => (this.running = null));
    }, this.o.intervalMs ?? 1000);
    this.timer.unref();
  }

  async stop(): Promise<void> {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    await this.running;
    await this.o.close?.();
  }

  stats(): unknown {
    return { tenants: this.store.size, window_s: this.store.windowS, polls: this.polls };
  }

  /** One poll: every subscribed tenant read and recorded; tenants nobody watches any more are forgotten. */
  async poll(): Promise<void> {
    const t0 = performance.now();
    const want = new Set(this.tenants());
    for (const t of this.store.tenants()) if (!want.has(t)) this.store.forget(t); // deleting while iterating a Map is safe
    if (want.size === 0) return;
    const now = this.clock();
    const sec = Math.floor(now / 1000) * 1000;
    const day = usageDay(now);
    const list = [...want];
    let res: [Error | null, unknown][] | null = null;
    try {
      const p = this.redis.pipeline();
      for (const t of list) p.hmget(usageKey(t, day), 'allowed', 'denied', 'payload');
      res = await p.exec();
    } catch {
      res = null;
    }
    for (let i = 0; i < list.length; i++) {
      const r = res?.[i];
      let read: UsageRead | null = null;
      if (r && !r[0] && Array.isArray(r[1])) {
        const [a, d, p] = r[1] as unknown[];
        read = { allowed: num(a), denied: num(d), payload: num(p) };
      }
      this.store.record(list[i]!, sec, day, read);
    }
    this.polls[res !== null ? 'ok' : 'error']++;
    this.o.onPoll?.(list.length, res !== null, (performance.now() - t0) / 1000);
  }
}
