// Readiness as a set of named checks. /readyz is 200 only when every check passes and the instance is not draining.
// Readiness never depends on connected clients (cloud-readiness rule 4).
//
// Checks registered by later steps: warmup (2: aggregates.out replayed to the start high watermark), kafka (2),
// redis (1: ticket single use). Step 0 registers warmup as already done (nothing to replay yet).

export type CheckFn = () => boolean | Promise<boolean>;

export class Readiness {
  private readonly checks = new Map<string, CheckFn>();
  private drainingSince: number | null = null;

  register(name: string, fn: CheckFn): void {
    if (this.checks.has(name)) throw new Error(`readiness check "${name}" registered twice`);
    this.checks.set(name, fn);
  }

  startDraining(now = Date.now()): void {
    this.drainingSince ??= now;
  }

  get draining(): boolean {
    return this.drainingSince !== null;
  }

  async evaluate(): Promise<{ ready: boolean; draining: boolean; checks: Record<string, boolean> }> {
    const checks: Record<string, boolean> = {};
    for (const [name, fn] of this.checks) {
      try {
        checks[name] = await fn();
      } catch {
        checks[name] = false;
      }
    }
    const ready = !this.draining && Object.values(checks).every(Boolean);
    return { ready, draining: this.draining, checks };
  }
}
