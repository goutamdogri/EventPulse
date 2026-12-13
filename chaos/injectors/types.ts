// The injector contract (Stage 7 step 10.3). An injector:
//   - checks its parameters (pure: `chaos validate` runs it on every experiment file),
//   - states its scope (namespaces, pods, nodes, cluster-wide) so the runner can refuse a fault outside the blast radius,
//   - REGISTERS ITS REVERT BEFORE IT CHANGES ANYTHING (`register(undo)`), then applies the fault.
// A revert is data (an Undo), not a closure: the runner keeps every registered Undo in the lock ConfigMap, so
// `chaos revert-all` can undo a run whose runner was killed (SIGKILL, a laptop that went to sleep). Faults that live
// inside a pod (tc, iptables, a filled file, a stress loop) also revert themselves at a deadline (debug.ts).

export type Env = 'local' | 'cloud';
export type Params = Record<string, unknown>;

export type Undo =
  | { kind: 'none'; why: string }
  | { kind: 'helm-rollback'; ns: string; release: string; revision: number }
  | { kind: 'uncordon'; node: string }
  | { kind: 'docker-start'; container: string }
  | { kind: 'ec2-start'; instance: string; region: string }
  | { kind: 'debug-stop'; ns: string; pod: string; container: string }
  | { kind: 'delete'; ns?: string; resource: string }
  | { kind: 'scale'; ns: string; resource: string; replicas: number }
  | { kind: 'annotate'; ns: string; resource: string; key: string; value: string | null }
  | { kind: 'patch'; ns: string; resource: string; patch: unknown }
  | { kind: 'secret-data'; ns: string; name: string; data: Record<string, string> }
  | { kind: 'command'; cmd: string; args: string[]; why: string };

export interface Scope {
  namespaces: string[];
  pods?: number;
  nodes?: number;
  clusterWide?: boolean;
}

export interface Ctx {
  /** run id: labels and annotations carry it (chaos.eventpulse/run) */
  run: string;
  /** kube context (every kubectl / helm call names it) */
  kubeContext: string;
  env: Env;
  /** in-pod faults revert themselves after this many seconds even if nobody reverts them */
  deadlineS: number;
  log: (msg: string) => void;
  /** an index for unique names within the run */
  seq: number;
}

export interface Injector {
  name: string;
  /** what the fault does, for the report and `chaos list` */
  summary: string;
  /** environments it can run in */
  envs: Env[];
  check: (p: Params) => string[];
  scope: (p: Params) => Scope;
  apply: (ctx: Ctx, p: Params, register: (u: Undo) => Promise<void>) => Promise<string>;
}

export const RUN_LABEL = 'chaos.eventpulse/run';

// ---------------------------------------------------------------------------------------------- parameter helpers
export interface TargetRef {
  ns: string;
  selector: string;
  container?: string;
}
export function target(p: Params, key = 'target'): TargetRef | null {
  const t = p[key] as Partial<TargetRef> | undefined;
  if (!t || typeof t !== 'object' || typeof t.ns !== 'string' || typeof t.selector !== 'string') return null;
  return { ns: t.ns, selector: t.selector, container: typeof t.container === 'string' ? t.container : undefined };
}
export const needTarget = (p: Params, key = 'target'): string[] => (target(p, key) ? [] : [`${key}: { ns, selector[, container] } is required`]);
export const str = (p: Params, k: string): string | undefined => (typeof p[k] === 'string' ? (p[k] as string) : undefined);
export const int = (p: Params, k: string, d: number): number => (typeof p[k] === 'number' && Number.isInteger(p[k]) ? (p[k] as number) : d);
export function oneOf(p: Params, k: string, values: readonly string[], required = true): string[] {
  const v = p[k];
  if (v === undefined) return required ? [`${k} is required (${values.join(' | ')})`] : [];
  return values.includes(String(v)) ? [] : [`${k} must be one of ${values.join(' | ')}, got ${JSON.stringify(v)}`];
}
/** "200ms", "1s" for tc; "1%" for loss */
export const tcTime = (v: unknown): boolean => typeof v === 'string' && /^[0-9]+(us|ms|s)$/.test(v);
export const percent = (v: unknown): boolean => typeof v === 'string' && /^[0-9]+(\.[0-9]+)?%$/.test(v) && Number.parseFloat(v) <= 100;
export const size = (v: unknown): boolean => typeof v === 'string' && /^[0-9]+(Ki|Mi|Gi)$/.test(v);
export function sizeBytes(v: string): number {
  const m = /^([0-9]+)(Ki|Mi|Gi)$/.exec(v);
  if (!m) throw new Error(`bad size ${v}`);
  return Number(m[1]) * { Ki: 2 ** 10, Mi: 2 ** 20, Gi: 2 ** 30 }[m[2] as 'Ki' | 'Mi' | 'Gi'];
}
