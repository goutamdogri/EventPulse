// A circuit breaker with an injectable clock. Built for the Kafka producer (S2-F5), moved here in S5-F4 (step 6)
// so the limiter (and later the notifier) share it.
//
//   closed    -> normal. Opens after `failureThreshold` consecutive failures, or (optional `errorRate`) when more
//                than `threshold` of the calls in the last `windowMs` failed, with at least `minCalls` calls.
//   open      -> tryAcquire() is false (callers fail fast, the dependency is not called) for `cooldownMs`.
//   half-open -> after the cooldown exactly ONE call is let through as a probe; everything else is still
//                rejected until the probe settles. Success closes, failure re-opens for a new cooldown.
//
// failureThreshold = 0 disables the breaker (unbounded mode, K10).
//
// The background Kafka health check (kafka-health.ts) also drives it, so it doesn't depend on user traffic:
// a failed check calls forceOpen() (fail fast at once), a passing check while open/half-open calls onSuccess().

export type BreakerState = 'closed' | 'open' | 'half-open';

export interface BreakerOptions {
  /** A failed half-open probe doubles the cooldown, up to this (S5-F8 notifier: 30 s doubling to 5 min). Default: fixed. */
  maxCooldownMs?: number;
  /** Open when more than `threshold` (0-1) of the calls in the last `windowMs` failed, if there were >= `minCalls`. */
  errorRate?: { threshold: number; windowMs: number; minCalls: number };
  /** Called on every transition (metrics: ep_ratelimit_breaker_state). */
  onStateChange?: (to: BreakerState) => void;
}

const SLOTS = 10;

export class CircuitBreaker {
  private st: BreakerState = 'closed';
  private failures = 0;
  private openedAt = 0;
  private probeTaken = false;
  // Error-rate window: SLOTS buckets of windowMs / SLOTS each.
  private readonly okIn = new Array<number>(SLOTS).fill(0);
  private readonly failIn = new Array<number>(SLOTS).fill(0);
  private slotStart = Number.NaN;
  private slot = 0;
  private lastReported: BreakerState = 'closed';
  /** The current cooldown: cooldownMs, doubled by each failed probe up to maxCooldownMs, reset by a success. */
  private cooldown: number;

  constructor(
    private readonly failureThreshold: number,
    private readonly cooldownMs: number,
    private readonly now: () => number = Date.now,
    private readonly o: BreakerOptions = {},
  ) {
    this.cooldown = cooldownMs;
  }

  /** When an open breaker lets its next probe through (event time of now()); null when closed. */
  get halfOpenAt(): number | null {
    return this.st === 'closed' ? null : this.openedAt + this.cooldown;
  }

  /** The cooldown the breaker is using now (ms). */
  get currentCooldownMs(): number {
    return this.cooldown;
  }

  /** Consecutive failures counted while closed. */
  get consecutiveFailures(): number {
    return this.failures;
  }

  get enabled() {
    return this.failureThreshold > 0;
  }

  state(): BreakerState {
    if (this.st === 'open' && this.now() - this.openedAt >= this.cooldown) return 'half-open';
    return this.st;
  }

  /** Ask before calling the dependency. Taking the probe slot is part of the call. */
  tryAcquire(): boolean {
    if (!this.enabled) return true;
    const s = this.state();
    if (s === 'closed') return true;
    if (s === 'half-open') {
      this.set('half-open');
      if (this.probeTaken) return false;
      this.probeTaken = true;
      return true;
    }
    return false;
  }

  onSuccess(): void {
    this.failures = 0;
    this.probeTaken = false;
    this.cooldown = this.cooldownMs;
    if (this.st === 'closed') this.count(true);
    else this.resetWindow();
    this.set('closed');
  }

  /** Give back a half-open probe slot that was taken but not used (the call was abandoned before reaching the dependency). */
  cancelProbe(): void {
    this.probeTaken = false;
  }

  /** Open now (the health check saw Kafka down). Each call restarts the cooldown. No-op when disabled. */
  forceOpen(): void {
    if (!this.enabled) return;
    this.open();
  }

  /** Only call for "dependency unavailable" failures: a bad request must not open the breaker. */
  onFailure(): void {
    if (!this.enabled) return;
    this.failures++;
    const probeFailed = this.st === 'half-open';
    if (probeFailed && this.o.maxCooldownMs !== undefined) this.cooldown = Math.min(this.cooldown * 2, Math.max(this.cooldownMs, this.o.maxCooldownMs));
    if (probeFailed || this.failures >= this.failureThreshold || (this.st === 'closed' && this.count(false))) this.open();
  }

  /** Error rate in the current window (0 without calls). */
  errorRate(): number {
    this.advance();
    const ok = this.okIn.reduce((a, b) => a + b, 0);
    const fail = this.failIn.reduce((a, b) => a + b, 0);
    return ok + fail === 0 ? 0 : fail / (ok + fail);
  }

  private open(): void {
    this.openedAt = this.now();
    this.probeTaken = false;
    this.resetWindow();
    this.set('open');
  }

  private set(to: BreakerState): void {
    this.st = to;
    if (to !== this.lastReported) {
      this.lastReported = to;
      this.o.onStateChange?.(to);
    }
  }

  /** Records one call; true when the error-rate rule says open. */
  private count(ok: boolean): boolean {
    const r = this.o.errorRate;
    if (!r) return false;
    this.advance();
    if (ok) this.okIn[this.slot]++;
    else this.failIn[this.slot]++;
    if (ok) return false;
    const okN = this.okIn.reduce((a, b) => a + b, 0);
    const failN = this.failIn.reduce((a, b) => a + b, 0);
    return okN + failN >= r.minCalls && failN / (okN + failN) > r.threshold;
  }

  private advance(): void {
    const r = this.o.errorRate;
    if (!r) return;
    const width = r.windowMs / SLOTS;
    const now = this.now();
    if (Number.isNaN(this.slotStart)) this.slotStart = now;
    let steps = Math.floor((now - this.slotStart) / width);
    if (steps <= 0) return;
    if (steps >= SLOTS) {
      this.resetWindow();
      this.slotStart = now;
      return;
    }
    this.slotStart += steps * width;
    while (steps-- > 0) {
      this.slot = (this.slot + 1) % SLOTS;
      this.okIn[this.slot] = 0;
      this.failIn[this.slot] = 0;
    }
  }

  private resetWindow(): void {
    this.okIn.fill(0);
    this.failIn.fill(0);
  }
}
