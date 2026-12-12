// Detached sessions (S9-F4, plan step 5.3). When a connection ends, its subscriptions are kept for GW_RESUME_TTL_MS:
// they stay in their groups, and what changes meanwhile is merged into their pending maps (the step 4 mechanism),
// bounded by each subscription's key space. Each subscription also has a ring of its last frames as they were sent
// (`Subscription.ring`), so a client that reconnects in time gets exactly the frames it missed, then one update.
//
// Memory: total bytes of the detached rings + pending cells are capped by GW_RESUME_MAX_BYTES; above it the oldest
// detached sessions go first (their clients get a snapshot, reason "expired"). A detached session is only ever
// resumed by a connection of the same tenant (the decision table is in SubscriptionIndex.subscribe).

import type { Subscription } from './subscriptions.js';

export interface ResumeConfig {
  /** false: nothing is kept; every reconnect starts from a snapshot. */
  enabled: boolean;
  ttlMs: number;
  /** Frames kept per subscription (GW_RESUME_FRAMES). */
  frames: number;
  /** Bytes kept per subscription ring; older frames beyond it are dropped even if fewer than `frames`. */
  ringBytes: number;
  /** Total over all detached sessions. */
  maxBytes: number;
}

export interface Detached {
  session: string;
  tenant: string;
  at: number;
  subs: Map<string, Subscription>;
}

/** A pending cell counted at this size for the byte cap (a wire cell is about 80 bytes of JSON). */
const PENDING_CELL_BYTES = 120;

export const detachedBytes = (d: Detached): number => {
  let n = 0;
  for (const s of d.subs.values()) n += s.ringBytes + (s.pending.size + s.pendingRemove.size) * PENDING_CELL_BYTES;
  return n;
};

export class ResumeStore {
  /** Insertion order = detach order: the first entries are the oldest. */
  private readonly detached = new Map<string, Detached>();
  private timer: NodeJS.Timeout | null = null;

  constructor(
    readonly cfg: ResumeConfig,
    private readonly drop: (sub: Subscription) => void,
    private readonly now: () => number = Date.now,
    private readonly hooks: { onEvicted?(reason: 'ttl' | 'bytes'): void } = {},
  ) {}

  get size(): number {
    return this.detached.size;
  }

  bytes(): number {
    let n = 0;
    for (const d of this.detached.values()) n += detachedBytes(d);
    return n;
  }

  start(): void {
    if (this.timer || !this.cfg.enabled) return;
    this.timer = setInterval(() => this.sweep(), Math.min(1_000, this.cfg.ttlMs));
    this.timer.unref();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }

  detach(session: string, tenant: string, subs: Map<string, Subscription>): void {
    if (!this.cfg.enabled || subs.size === 0) {
      for (const s of subs.values()) this.drop(s);
      return;
    }
    for (const s of subs.values()) s.detached = true;
    this.detached.set(session, { session, tenant, at: this.now(), subs });
    this.enforceBytes();
  }

  get(session: string): Detached | undefined {
    const d = this.detached.get(session);
    if (d && this.now() - d.at > this.cfg.ttlMs) {
      this.evict(d, 'ttl');
      return undefined;
    }
    return d;
  }

  /** Takes one subscription out (resumed, or replaced by a fresh one). The session goes once it has none left. */
  take(d: Detached, id: string): Subscription | undefined {
    const s = d.subs.get(id);
    if (!s) return undefined;
    d.subs.delete(id);
    s.detached = false;
    if (d.subs.size === 0) this.detached.delete(d.session);
    return s;
  }

  sweep(): void {
    const now = this.now();
    for (const d of [...this.detached.values()]) if (now - d.at > this.cfg.ttlMs) this.evict(d, 'ttl');
    this.enforceBytes();
  }

  /** Drops the oldest detached sessions until the total is under the cap. */
  enforceBytes(): void {
    let total = this.bytes();
    for (const d of [...this.detached.values()]) {
      if (total <= this.cfg.maxBytes) break;
      total -= detachedBytes(d);
      this.evict(d, 'bytes');
    }
  }

  private evict(d: Detached, reason: 'ttl' | 'bytes'): void {
    this.detached.delete(d.session);
    for (const s of d.subs.values()) this.drop(s);
    this.hooks.onEvicted?.(reason);
  }

  clear(): void {
    for (const d of [...this.detached.values()]) {
      this.detached.delete(d.session);
      for (const s of d.subs.values()) this.drop(s);
    }
  }
}
