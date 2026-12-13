// Reconnect delays: exponential backoff with full jitter, so a gateway restart spreads its clients' reconnects over a
// window instead of a wall (PRD U3, protocol §8.7). Floors come from the server: a `slow` close, Retry-After, goaway.

export interface BackoffOptions {
  /** first delay's ceiling, ms */
  baseMs?: number;
  /** largest delay, ms */
  capMs?: number;
  /** connected this long without a close: the attempt counter resets (a crash loop never fast-reconnects) */
  stableMs?: number;
  random?: () => number;
}

/** Smallest wait after a close of this code, before jitter (protocol §5: `slow` and policy closes back off). */
export function closeFloorMs(code: number | undefined): number {
  switch (code) {
    case 4009: // slow: the client could not keep up; reconnecting fast would make it worse
      return 5_000;
    case 4008: // policy
    case 1009: // too big
    case 4400: // protocol error
      return 10_000;
    default:
      return 0;
  }
}

export class Backoff {
  private attempt = 0;
  private connectedAt: number | undefined;
  private readonly baseMs: number;
  private readonly capMs: number;
  private readonly stableMs: number;
  private readonly random: () => number;

  constructor(o: BackoffOptions = {}) {
    this.baseMs = o.baseMs ?? 500;
    this.capMs = o.capMs ?? 30_000;
    this.stableMs = o.stableMs ?? 30_000;
    this.random = o.random ?? Math.random;
  }

  get attempts(): number {
    return this.attempt;
  }

  /** The connection opened (hello received). The counter resets only once it has stayed up for `stableMs`. */
  connected(now: number): void {
    this.connectedAt = now;
  }

  /**
   * Delay before the next attempt. Full jitter: uniform in [0, min(cap, base x 2^attempt)], then at least `floorMs`
   * (a server-given floor gets its own jitter on top, up to a second, so a drained instance's clients do not all
   * return on the same millisecond).
   */
  next(now: number, floorMs = 0): number {
    if (this.connectedAt !== undefined && now - this.connectedAt >= this.stableMs) this.attempt = 0;
    this.connectedAt = undefined;
    const ceiling = Math.min(this.capMs, this.baseMs * 2 ** this.attempt);
    this.attempt = Math.min(this.attempt + 1, 30);
    const jittered = this.random() * ceiling;
    if (floorMs <= 0) return jittered;
    return Math.max(jittered, floorMs + this.random() * Math.min(1_000, floorMs));
  }

  reset(): void {
    this.attempt = 0;
    this.connectedAt = undefined;
  }
}
