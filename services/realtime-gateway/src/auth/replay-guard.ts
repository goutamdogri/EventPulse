// Single use of a ticket (plan step 1, ADR 0028): the first handshake that presents a jti claims it in the main Redis
// with SET NX and a TTL that outlives the ticket; any later presentation finds the key and is refused as "replayed".
// Every gateway instance shares the key, so a ticket cannot be used once per instance either.

import type { Redis } from '@eventpulse/redis';

export type ClaimResult = 'ok' | 'replayed' | 'unavailable';

export interface ReplayGuard {
  claim(jti: string, ttlMs: number): Promise<ClaimResult>;
  /** For /readyz with TICKET_REPLAY_POLICY=closed. */
  healthy(): boolean;
  close(): Promise<void>;
}

/** Redis key of a claimed ticket. The hash tag keeps it on one node of a cluster/ring if ever moved there. */
export const jtiKey = (jti: string) => `rt:jti:{${jti}}`;

export class RedisReplayGuard implements ReplayGuard {
  constructor(private readonly redis: Redis) {}

  async claim(jti: string, ttlMs: number): Promise<ClaimResult> {
    try {
      const r = await this.redis.set(jtiKey(jti), '1', 'PX', Math.max(1_000, Math.ceil(ttlMs)), 'NX');
      return r === 'OK' ? 'ok' : 'replayed';
    } catch {
      return 'unavailable';
    }
  }

  healthy(): boolean {
    return this.redis.status === 'ready';
  }

  async close(): Promise<void> {
    await this.redis.quit().catch(() => this.redis.disconnect());
  }
}

/** Tests and single-process dev: the same semantics in memory. */
export class MemoryReplayGuard implements ReplayGuard {
  private readonly seen = new Map<string, number>();
  down = false;

  constructor(private readonly now: () => number = Date.now) {}

  async claim(jti: string, ttlMs: number): Promise<ClaimResult> {
    if (this.down) return 'unavailable';
    const t = this.now();
    for (const [k, exp] of this.seen) if (exp <= t) this.seen.delete(k);
    if (this.seen.has(jti)) return 'replayed';
    this.seen.set(jti, t + ttlMs);
    return 'ok';
  }

  healthy(): boolean {
    return !this.down;
  }

  async close(): Promise<void> {}
}
