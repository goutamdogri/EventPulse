// Step 10.3: the scenario runner. Prints the timeline (what to point at, and when), starts the load, writes a marker
// at each phase change (event type demo_marker + a Grafana annotation), runs each phase's action, and always cleans
// up: a fault that is still in place (a stopped broker, a killed process, a toxic) is undone on Ctrl-C or on error,
// newest first. After `chaos` and `full`, the audit reconciles the run's events ("audit shows no loss").
//
// Every effect goes through Actions: the CLI's implementation spawns k6 / docker / node and calls HTTP APIs
// (actions.ts); the unit tests use a recording fake. --dry-run prints the timeline and calls nothing.

import type { LoadPlan, Scenario } from './scenarios.ts';
import { totalSeconds } from './scenarios.ts';

export interface Actions {
  /** starts the ingest load for `seconds`; resolves once it runs (the k6 process ends by itself) */
  startLoad(plan: LoadPlan, seconds: number, runId: string): Promise<void>;
  stopLoad(): Promise<void>;
  startFlood(f: NonNullable<Scenario['flood']>, seconds: number): Promise<void>;
  stopFlood(): Promise<void>;
  marker(scenario: string, phase: string, text: string): Promise<void>;
  dockerStop(container: string): Promise<void>;
  dockerStart(container: string): Promise<void>;
  /** SIGKILL a `make up` process by its .run/<name>.pid */
  killService(name: string): Promise<void>;
  /** start it again the way `make up` does, wait for /readyz */
  startService(name: string): Promise<void>;
  toxicAdd(proxy: string, name: string, attributes: Record<string, number>): Promise<void>;
  toxicRemove(proxy: string, name: string): Promise<void>;
  auditStart(runId: string): Promise<void>;
  /** reconcile; returns the audit's exit code (0 reconciled, 1 possible loss, 2 not drained) */
  auditEnd(runId: string): Promise<number>;
  /** problems that would make the system unhealthy after a scenario (none = healthy) */
  health(): Promise<string[]>;
  sleep(ms: number, signal: AbortSignal): Promise<void>;
  log(line: string): void;
}

/** Undo actions for faults in place, by key; the newest first. */
export class CleanupStack {
  private readonly items: { key: string; undo: () => Promise<void> }[] = [];

  push(key: string, undo: () => Promise<void>): void {
    this.items.push({ key, undo });
  }

  /** the fault was undone by the scenario itself */
  settle(key: string): void {
    const i = this.items.findLastIndex((x) => x.key === key);
    if (i >= 0) this.items.splice(i, 1);
  }

  get keys(): string[] {
    return this.items.map((x) => x.key);
  }

  /** runs every pending undo, newest first; one failing does not stop the others */
  async run(log: (s: string) => void): Promise<void> {
    while (this.items.length) {
      const x = this.items.pop()!;
      try {
        log(`cleanup: ${x.key}`);
        await x.undo();
      } catch (e) {
        log(`cleanup ${x.key} failed: ${(e as Error).message}`);
      }
    }
  }
}

/** Wraps Actions so every fault registers its undo (and the scenario's own undo settles it). */
export function guarded(a: Actions, stack: CleanupStack): Actions {
  return {
    ...a,
    startLoad: async (p, s, r) => {
      stack.push('load', () => a.stopLoad());
      await a.startLoad(p, s, r);
    },
    startFlood: async (f, s) => {
      stack.push('flood', () => a.stopFlood());
      await a.startFlood(f, s);
    },
    dockerStop: async (c) => {
      stack.push(`docker:${c}`, () => a.dockerStart(c));
      await a.dockerStop(c);
    },
    dockerStart: async (c) => {
      await a.dockerStart(c);
      stack.settle(`docker:${c}`);
    },
    killService: async (n) => {
      stack.push(`service:${n}`, () => a.startService(n));
      await a.killService(n);
    },
    startService: async (n) => {
      await a.startService(n);
      stack.settle(`service:${n}`);
    },
    toxicAdd: async (p, n, attrs) => {
      stack.push(`toxic:${p}/${n}`, () => a.toxicRemove(p, n));
      await a.toxicAdd(p, n, attrs);
    },
    toxicRemove: async (p, n) => {
      await a.toxicRemove(p, n);
      stack.settle(`toxic:${p}/${n}`);
    },
  };
}

const mmss = (s: number) => `${String(Math.floor(s / 60)).padStart(2, '0')}:${String(s % 60).padStart(2, '0')}`;

export function timeline(sc: Scenario): string[] {
  const out = [`${sc.title} (${mmss(totalSeconds(sc))})`];
  let t = 0;
  for (const p of sc.phases) {
    out.push(`  ${mmss(t)}  ${p.name.padEnd(22)} ${String(p.seconds).padStart(4)} s  show: ${p.show}`);
    out.push(`  ${' '.repeat(5)}  ${' '.repeat(22)}         say:  ${p.say}`);
    t += p.seconds;
  }
  if (sc.audit) out.push(`  ${mmss(t)}  audit (reconcile this run's events against ClickHouse)`);
  return out;
}

export interface RunResult {
  phases: string[];
  aborted: boolean;
  audit: number | null;
  /** health problems after the run (smoke checks this is empty) */
  problems: string[];
}

export async function runScenario(sc: Scenario, actions: Actions, o: { dryRun?: boolean; runId: string; signal?: AbortSignal; checkHealth?: boolean }): Promise<RunResult> {
  for (const l of timeline(sc)) actions.log(l);
  const res: RunResult = { phases: [], aborted: false, audit: null, problems: [] };
  if (o.dryRun) {
    actions.log('dry run: nothing started');
    return res;
  }
  const signal = o.signal ?? new AbortController().signal;
  const stack = new CleanupStack();
  const a = guarded(actions, stack);
  const total = totalSeconds(sc);
  try {
    if (sc.audit) await a.auditStart(o.runId);
    await a.startLoad(sc.load, total, o.runId);
    if (sc.flood) await a.startFlood(sc.flood, total);
    for (const p of sc.phases) {
      if (signal.aborted) break;
      res.phases.push(p.name);
      await a.marker(sc.name, p.name, p.say).catch((e) => a.log(`marker failed (ignored): ${(e as Error).message}`));
      a.log(`>> ${p.name}: ${p.show}`);
      await p.enter?.(a);
      await a.sleep(p.seconds * 1000, signal);
    }
    // the load ends by itself at `total`; this only waits for k6's summary
    await a.stopLoad();
    stack.settle('load');
  } catch (e) {
    if (!signal.aborted) throw e;
  } finally {
    res.aborted = signal.aborted;
    await stack.run(a.log);
  }
  if (sc.audit && !res.aborted) {
    res.audit = await a.auditEnd(o.runId);
    a.log(res.audit === 0 ? 'audit: reconciled, no loss' : res.audit === 1 ? 'audit: a critical check FAILED (possible loss)' : 'audit: not drained in time');
  }
  if (o.checkHealth) {
    res.problems = await a.health();
    a.log(res.problems.length ? `NOT healthy: ${res.problems.join('; ')}` : 'healthy: every /readyz 200, no stopped containers, no toxics');
  }
  return res;
}
