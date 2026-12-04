// S5-F8 (step 9c): bulkheads. A semaphore per endpoint (webhook_endpoints.max_concurrency) and per tenant
// (tenant_limits.action_concurrency), tried WITHOUT waiting (an action over a cap is deferred, never blocking the
// partition), and a global worker pool (NOTIFIER_WORKERS) that the consumer DOES wait for (back-pressure).
export class KeyedSemaphore {
  private readonly used = new Map<string, number>();

  tryAcquire(key: string, max: number): boolean {
    const n = this.used.get(key) ?? 0;
    if (n >= max) return false;
    this.used.set(key, n + 1);
    return true;
  }

  release(key: string): void {
    const n = this.used.get(key) ?? 0;
    if (n <= 1) this.used.delete(key);
    else this.used.set(key, n - 1);
  }

  of(key: string): number {
    return this.used.get(key) ?? 0;
  }
}

export class WorkerPool {
  private busy = 0;
  private readonly waiters: (() => void)[] = [];

  constructor(readonly size: number) {}

  get inUse(): number {
    return this.busy;
  }

  async acquire(): Promise<void> {
    if (this.busy < this.size) {
      this.busy++;
      return;
    }
    await new Promise<void>((r) => this.waiters.push(r));
  }

  release(): void {
    const next = this.waiters.shift();
    if (next) next(); // hand the slot over
    else this.busy = Math.max(0, this.busy - 1);
  }
}
