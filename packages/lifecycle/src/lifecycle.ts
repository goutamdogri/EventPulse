// One health state and one shutdown for every service (Stage 7 step 1b, S7-F1).
//
// Health
//   GET /healthz   200 while the event loop runs. No check, no I/O, no await: a slow or dead dependency never makes
//                  an orchestrator kill a process that would recover by itself (docs: notebook/ops-notes.md).
//   GET /readyz    200 only in state `ready` with every critical check passing; 503 otherwise. The body lists every
//                  check (ok, critical, detail, age), so `kubectl describe` and a human see why.
//   Checks:
//     check(name, fn)                       fn is synchronous state (consumer joined, producer connected): read on
//                                           every /readyz, never awaited
//     check(name, fn, { refreshMs })        fn may do I/O (SELECT 1, a ClickHouse ping): run in the background every
//                                           refreshMs with a timeout, /readyz reads the cached result
//     { critical: false }                   shown in the body, never fails readiness
//   States: starting (not ready until started()) -> ready -> draining (shutdown began: /readyz 503 at once) -> stopped.
//
// Shutdown (SIGTERM / SIGINT, once; a second signal exits at once with 130 / 143)
//   1. state = draining: /readyz answers 503 from now on
//   2. wait readinessDelayMs (SHUTDOWN_READINESS_DELAY_MS, default 0): only off Kubernetes, where nothing else gives
//      load balancers time to see the 503. On Kubernetes the pod's preStop sleep does it (step 3b).
//   3. the phases, in the order they were registered, each bounded by its timeout: a phase that times out or throws
//      is logged and the next one runs (later phases still release locks and connections)
//   4. exit 0. A global deadline (deadlineMs, SHUTDOWN_DEADLINE_MS, default 25000: below Kubernetes' default
//      terminationGracePeriodSeconds of 30) exits 1 if the phases are not done by then.
//   Each phase's duration is the gauge ep_shutdown_phase_seconds{phase} and a log line.
import type { IncomingMessage, ServerResponse } from 'node:http';
import { Gauge } from '@prometheus-io/client';
import { getLogger } from '@eventpulse/logger';
import type { Registry } from '@prometheus-io/client';

export type LifecycleState = 'starting' | 'ready' | 'draining' | 'stopped';
export interface CheckResult {
  ok: boolean;
  detail?: string;
}
type CheckValue = boolean | CheckResult;
export type CheckFn = () => CheckValue | Promise<CheckValue>;

export interface CheckOptions {
  /** Default true: a failing critical check makes /readyz 503. */
  critical?: boolean;
  /** Set for a check that does I/O: it runs in the background every refreshMs and /readyz reads the last result. */
  refreshMs?: number;
  /** Background checks only: a run slower than this counts as failed (default 1000). */
  timeoutMs?: number;
}

interface Check {
  name: string;
  fn: CheckFn;
  critical: boolean;
  refreshMs?: number;
  timeoutMs: number;
  last?: { ok: boolean; detail?: string; at: number };
  timer?: NodeJS.Timeout;
  running?: boolean;
}

export interface PhaseOptions {
  /** Default 10000. The global deadline still applies. */
  timeoutMs?: number;
}
interface Phase {
  name: string;
  fn: () => unknown | Promise<unknown>;
  timeoutMs: number;
}

export interface LifecycleOptions {
  service: string;
  /** The service's metrics registry (ep_shutdown_phase_seconds is registered there). */
  registry?: Registry;
  log?: (s: string) => void;
  /** SHUTDOWN_DEADLINE_MS (default 25000). */
  deadlineMs?: number;
  /** SHUTDOWN_READINESS_DELAY_MS (default 0). */
  readinessDelayMs?: number;
  exit?: (code: number) => void;
  now?: () => number;
}

export interface HealthBody {
  status: string;
  state: LifecycleState;
  checks: Record<string, { ok: boolean; critical: boolean; detail?: string; age_ms?: number }>;
}

const withTimeout = <T>(p: Promise<T>, ms: number, what: string) =>
  new Promise<T>((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(`${what} timed out after ${ms} ms`)), ms);
    t.unref?.();
    p.then(
      (v) => {
        clearTimeout(t);
        resolve(v);
      },
      (e) => {
        clearTimeout(t);
        reject(e);
      },
    );
  });

// A failing check always says something (a bare `false` from ping() included), so /readyz explains every 503.
const asResult = (v: CheckValue): CheckResult => {
  const r = typeof v === 'boolean' ? { ok: v } : v;
  return r.ok || r.detail ? r : { ...r, detail: 'check returned false' };
};

/** SHUTDOWN_DEADLINE_MS and SHUTDOWN_READINESS_DELAY_MS from an environment (invalid values: the defaults are not
 * guessed, the caller's config loader validates them; here a bad value falls back with a warning). */
export function shutdownEnv(env: Record<string, string | undefined> = process.env): { deadlineMs: number; readinessDelayMs: number } {
  const n = (k: string, d: number) => {
    const raw = env[k];
    if (raw === undefined || raw === '') return d;
    const v = Number(raw);
    if (!Number.isInteger(v) || v < 0) {
      getLogger().warn(`[lifecycle] ${k}="${raw}" is not a non-negative integer: using ${d}`);
      return d;
    }
    return v;
  };
  return { deadlineMs: n('SHUTDOWN_DEADLINE_MS', 25_000), readinessDelayMs: n('SHUTDOWN_READINESS_DELAY_MS', 0) };
}

export class Lifecycle {
  readonly service: string;
  private st: LifecycleState = 'starting';
  private readonly checks: Check[] = [];
  private readonly phases: Phase[] = [];
  private readonly log: (s: string) => void;
  private readonly exit: (code: number) => void;
  private readonly now: () => number;
  private readonly deadlineMs: number;
  private readonly readinessDelayMs: number;
  private readonly phaseGauge?: Gauge<'phase'>;
  private shutdownPromise?: Promise<void>;
  private signalsInstalled = false;
  private readonly drainingListeners: Array<() => void> = [];

  constructor(o: LifecycleOptions) {
    this.service = o.service;
    this.log = o.log ?? ((s) => getLogger().info(s));
    this.exit = o.exit ?? ((code) => process.exit(code));
    this.now = o.now ?? Date.now;
    const env = shutdownEnv();
    this.deadlineMs = o.deadlineMs ?? env.deadlineMs;
    this.readinessDelayMs = o.readinessDelayMs ?? env.readinessDelayMs;
    if (o.registry) {
      this.phaseGauge = new Gauge({ name: 'ep_shutdown_phase_seconds', help: 'Duration of each graceful-shutdown phase of this process (S7-F1).', labelNames: ['phase'], registers: [o.registry] });
    }
  }

  get state(): LifecycleState {
    return this.st;
  }
  get draining(): boolean {
    return this.st === 'draining' || this.st === 'stopped';
  }

  /** Called once when shutdown begins (state draining), before any phase: e.g. stop a poller. */
  onDraining(fn: () => void): this {
    this.drainingListeners.push(fn);
    return this;
  }

  check(name: string, fn: CheckFn, o: CheckOptions = {}): this {
    const c: Check = { name, fn, critical: o.critical ?? true, refreshMs: o.refreshMs, timeoutMs: o.timeoutMs ?? 1000 };
    this.checks.push(c);
    if (c.refreshMs) {
      void this.runCheck(c);
      c.timer = setInterval(() => void this.runCheck(c), c.refreshMs);
      c.timer.unref?.();
    }
    return this;
  }

  private async runCheck(c: Check): Promise<void> {
    if (c.running) return;
    c.running = true;
    try {
      const r = asResult(await withTimeout(Promise.resolve().then(c.fn), c.timeoutMs, `check ${c.name}`));
      c.last = { ok: r.ok, detail: r.detail, at: this.now() };
    } catch (e) {
      c.last = { ok: false, detail: (e as Error).message, at: this.now() };
    } finally {
      c.running = false;
    }
  }

  /** Run every background check now (tests; a service that wants a fresh result before its first ready). */
  async refresh(): Promise<void> {
    await Promise.all(this.checks.filter((c) => c.refreshMs).map((c) => this.runCheck(c)));
  }

  /** The service finished starting: readiness now follows the checks. */
  started(): this {
    if (this.st === 'starting') this.st = 'ready';
    return this;
  }

  liveness(): { ok: boolean; body: { status: string; state: LifecycleState } } {
    return { ok: true, body: { status: 'ok', state: this.st } };
  }

  readiness(): { ok: boolean; body: HealthBody } {
    const checks: HealthBody['checks'] = {};
    let ok = this.st === 'ready';
    for (const c of this.checks) {
      let r: { ok: boolean; detail?: string; age_ms?: number };
      if (c.refreshMs) {
        r = c.last ? { ok: c.last.ok, detail: c.last.detail, age_ms: this.now() - c.last.at } : { ok: false, detail: 'not checked yet' };
      } else {
        try {
          const v = c.fn();
          // A synchronous check must not return a promise (it would be awaited in the request path).
          r = v instanceof Promise ? { ok: false, detail: 'check returned a promise: register it with refreshMs' } : asResult(v);
        } catch (e) {
          r = { ok: false, detail: (e as Error).message };
        }
      }
      checks[c.name] = { ...r, critical: c.critical };
      if (c.critical && !r.ok) ok = false;
    }
    const status = ok ? 'ready' : this.st === 'starting' ? 'starting' : this.draining ? 'draining' : 'not_ready';
    return { ok, body: { status, state: this.st, checks } };
  }

  /** Serves GET /healthz and GET /readyz on a node:http server; returns false for any other request. */
  handle(req: IncomingMessage, res: ServerResponse): boolean {
    if (req.method !== 'GET' && req.method !== 'HEAD') return false;
    const path = (req.url ?? '/').split('?')[0];
    if (path !== '/healthz' && path !== '/readyz') return false;
    const r = path === '/healthz' ? this.liveness() : this.readiness();
    res.writeHead(r.ok ? 200 : 503, { 'content-type': 'application/json', 'cache-control': 'no-store' });
    res.end(JSON.stringify(r.body));
    return true;
  }

  /** A shutdown phase; phases run in registration order. */
  onShutdown(name: string, fn: () => unknown | Promise<unknown>, o: PhaseOptions = {}): this {
    this.phases.push({ name, fn, timeoutMs: o.timeoutMs ?? 10_000 });
    return this;
  }

  /** SIGTERM / SIGINT start the shutdown; a second signal exits at once (128 + signal number). */
  installSignalHandlers(): this {
    if (this.signalsInstalled) return this;
    this.signalsInstalled = true;
    const on = (sig: 'SIGTERM' | 'SIGINT', num: number) =>
      process.on(sig, () => {
        if (this.shutdownPromise) {
          this.log(`[${this.service}] second ${sig} during shutdown: exiting now`);
          this.exit(128 + num);
          return;
        }
        void this.shutdown(sig);
      });
    on('SIGTERM', 15);
    on('SIGINT', 2);
    return this;
  }

  /** Begin the shutdown (idempotent). Resolves after exit() was called. */
  shutdown(reason: string, exitCode = 0): Promise<void> {
    this.shutdownPromise ??= this.runShutdown(reason, exitCode);
    return this.shutdownPromise;
  }

  private async runShutdown(reason: string, exitCode: number): Promise<void> {
    const t0 = this.now();
    this.st = 'draining';
    for (const c of this.checks) if (c.timer) clearInterval(c.timer);
    for (const fn of this.drainingListeners) {
      try {
        fn();
      } catch (e) {
        this.log(`[${this.service}] shutdown: draining listener failed: ${(e as Error).message}`);
      }
    }
    this.log(`[${this.service}] ${reason}: shutting down (readiness false; deadline ${this.deadlineMs} ms, phases: ${this.phases.map((p) => p.name).join(' -> ') || 'none'})`);
    let deadlineHit = false;
    const deadline = setTimeout(() => {
      deadlineHit = true;
      this.log(`[${this.service}] shutdown deadline of ${this.deadlineMs} ms passed: exiting 1`);
      this.exit(1);
    }, this.deadlineMs);
    deadline.unref?.();

    const run = async (name: string, fn: () => unknown, timeoutMs: number) => {
      const s = this.now();
      try {
        await withTimeout(Promise.resolve().then(fn), timeoutMs, `phase ${name}`);
        this.log(`[${this.service}] shutdown phase ${name}: done in ${this.now() - s} ms`);
      } catch (e) {
        this.log(`[${this.service}] shutdown phase ${name}: ${(e as Error).message} (after ${this.now() - s} ms); continuing`);
      } finally {
        this.phaseGauge?.labels(name).set((this.now() - s) / 1000);
      }
    };
    if (this.readinessDelayMs > 0) await run('readiness_delay', () => new Promise((r) => setTimeout(r, this.readinessDelayMs)), this.readinessDelayMs + 1000);
    for (const p of this.phases) {
      if (deadlineHit) return;
      await run(p.name, p.fn, p.timeoutMs);
    }
    if (deadlineHit) return;
    // packages/telemetry's batch span processor: send what is queued (process.exit would drop it), at most 2 s
    const flushTraces = (globalThis as Record<symbol, unknown>)[Symbol.for('eventpulse.telemetry.flush')] as (() => Promise<void>) | undefined;
    if (flushTraces) await run('flush_traces', flushTraces, 2_000);
    if (deadlineHit) return;
    clearTimeout(deadline);
    this.st = 'stopped';
    this.log(`[${this.service}] shutdown complete in ${this.now() - t0} ms: exiting ${exitCode}`);
    this.exit(exitCode);
  }

  /** Stop the background checks without a shutdown (tests). */
  dispose(): void {
    for (const c of this.checks) if (c.timer) clearInterval(c.timer);
  }
}
