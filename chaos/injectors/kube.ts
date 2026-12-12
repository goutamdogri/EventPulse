// kubectl / helm / docker / aws for the injectors and the runner: every call names the kube context explicitly.
import { execFile } from 'node:child_process';
import { resolve } from 'node:path';
import { promisify } from 'node:util';

export const ROOT = resolve(import.meta.dirname, '../..');
const pexec = promisify(execFile);
export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export async function sh(cmd: string, args: string[], opts: { env?: Record<string, string>; timeoutMs?: number; input?: string } = {}): Promise<string> {
  const p = pexec(cmd, args, { cwd: ROOT, maxBuffer: 256 * 1024 * 1024, timeout: opts.timeoutMs ?? 0, env: { ...process.env, ...opts.env } });
  if (opts.input !== undefined) {
    p.child.stdin?.end(opts.input);
  }
  const { stdout } = await p;
  return stdout;
}
export const kubectl = (ctx: string, ...args: string[]) => sh('kubectl', ['--context', ctx, ...args]);
export const kubectlIn = (ctx: string, input: string, ...args: string[]) => sh('kubectl', ['--context', ctx, ...args], { input });
export async function kjson<T = any>(ctx: string, ...args: string[]): Promise<T> {
  return JSON.parse(await kubectl(ctx, ...args, '-o', 'json')) as T;
}
export const helm = (ctx: string, ...args: string[]) => sh('helm', ['--kube-context', ctx, ...args]);

/** NotFound / gone: the thing a revert would undo no longer exists (a killed pod took its fault with it) */
export const gone = (e: unknown): boolean => /NotFound|not found|no such|container not found|is not running|cannot exec/i.test(String((e as Error)?.message ?? e));

export interface Pod {
  name: string;
  uid: string;
  node: string;
  ip: string;
  ready: boolean;
  phase: string;
  terminating: boolean;
  containers: string[];
  created: string;
}
export async function pods(ctx: string, ns: string, selector: string): Promise<Pod[]> {
  const j = await kjson(ctx, '-n', ns, 'get', 'pods', '-l', selector);
  return j.items.map((p: any) => ({
    name: p.metadata.name,
    uid: p.metadata.uid,
    node: p.spec.nodeName ?? '',
    ip: p.status.podIP ?? '',
    phase: p.status.phase,
    ready: (p.status.conditions ?? []).some((c: any) => c.type === 'Ready' && c.status === 'True'),
    terminating: !!p.metadata.deletionTimestamp,
    containers: p.spec.containers.map((c: any) => c.name),
    created: p.metadata.creationTimestamp,
  }));
}
/** running, not terminating pods of a selector, the oldest first (deterministic picks) */
export async function livePods(ctx: string, ns: string, selector: string): Promise<Pod[]> {
  return (await pods(ctx, ns, selector)).filter((p) => p.phase === 'Running' && !p.terminating).sort((a, b) => a.created.localeCompare(b.created));
}
/** the IPs a pod's traffic to `selector` goes to: the pods' IPs and the ClusterIPs of the Services selecting them */
export async function destinationIps(ctx: string, ns: string, selector: string): Promise<string[]> {
  const ips = new Set<string>((await pods(ctx, ns, selector)).map((p) => p.ip).filter(Boolean));
  const svcs = await kjson(ctx, '-n', ns, 'get', 'svc', '-l', selector);
  for (const s of svcs.items) for (const ip of s.spec.clusterIPs ?? [s.spec.clusterIP]) if (ip && ip !== 'None') ips.add(ip);
  return [...ips].sort();
}
