// Faults inside a pod (tc netem, iptables, a filled file, CPU or IO hogs) run in an ephemeral debug container
// (`kubectl debug --profile=netadmin|sysadmin --target=<container>`): it shares the pod's network namespace, and with
// --target the container's process namespace, so /proc/1/root is the target container's filesystem. No sidecar,
// no Chaos Mesh, nothing to install.
//
// The container's script is a dead man's switch:
//   apply; touch /tmp/chaos-applied; sleep DEADLINE & wait; revert
// The runner's revert kills the sleep, so the script runs `revert` itself and the container exits 0. If the runner
// dies, the fault still goes away at the deadline. Every revert command is idempotent (`|| true`).
import { gone, kjson, kubectl, sleep } from './kube.ts';
import type { Ctx, Undo } from './types.ts';

export const DEBUG_IMAGE = process.env.CHAOS_DEBUG_IMAGE ?? 'nicolaka/netshoot:v0.13';

/** the ephemeral container's script (pure, unit-tested) */
export function deadManScript(apply: string, revert: string, deadlineS: number): string {
  return [
    'set -u',
    `revert() { ${revert}; }`,
    `( ${apply} ) || { echo "chaos: apply failed" >&2; revert; exit 3; }`,
    'touch /tmp/chaos-applied',
    `sleep ${Math.max(1, Math.round(deadlineS))} & echo $! > /tmp/chaos-sleep.pid`,
    'wait',
    'revert',
    'echo "chaos: reverted"',
  ].join('\n');
}
/** what the runner's revert execs inside the ephemeral container */
export const STOP = ['sh', '-c', 'kill "$(cat /tmp/chaos-sleep.pid)" 2>/dev/null || true'];

/** the name of the n-th ephemeral container of a run (unique per pod; DNS label rules) */
export const debugName = (run: string, seq: number) => `chaos-${run.replace(/[^a-z0-9]/g, '').slice(-10)}-${seq}`;

interface Status {
  running: boolean;
  exitCode: number | null;
}
async function status(ctx: Ctx, ns: string, pod: string, name: string): Promise<Status | null> {
  const p = await kjson(ctx.kubeContext, '-n', ns, 'get', 'pod', pod);
  const s = (p.status.ephemeralContainerStatuses ?? []).find((c: any) => c.name === name);
  if (!s) return null;
  return { running: !!s.state?.running, exitCode: s.state?.terminated ? s.state.terminated.exitCode : null };
}

/** start the fault in `pod` and wait until it is applied (the marker file exists); throws if apply failed */
export async function debugApply(
  ctx: Ctx,
  o: { ns: string; pod: string; container?: string; profile: 'netadmin' | 'sysadmin' | 'general'; apply: string; revert: string },
  register: (u: Undo) => Promise<void>,
): Promise<string> {
  const name = debugName(ctx.run, ctx.seq);
  await register({ kind: 'debug-stop', ns: o.ns, pod: o.pod, container: name });
  const script = deadManScript(o.apply, o.revert, ctx.deadlineS);
  const args = ['-n', o.ns, 'debug', `pod/${o.pod}`, `--image=${DEBUG_IMAGE}`, `--profile=${o.profile}`, `--container=${name}`];
  if (o.container) args.push(`--target=${o.container}`);
  await kubectl(ctx.kubeContext, ...args, '--', 'sh', '-c', script);
  const until = Date.now() + 120_000;
  while (Date.now() < until) {
    const s = await status(ctx, o.ns, o.pod, name);
    if (s?.exitCode !== null && s?.exitCode !== undefined) {
      const logs = await kubectl(ctx.kubeContext, '-n', o.ns, 'logs', o.pod, '-c', name).catch(() => '');
      throw new Error(`${name} in ${o.ns}/${o.pod} exited ${s.exitCode} before applying: ${logs.slice(-500)}`);
    }
    if (s?.running) {
      try {
        await kubectl(ctx.kubeContext, '-n', o.ns, 'exec', o.pod, '-c', name, '--', 'test', '-f', '/tmp/chaos-applied');
        return name;
      } catch {
        /* not yet */
      }
    }
    await sleep(1000);
  }
  throw new Error(`${name} in ${o.ns}/${o.pod}: not applied within 120 s (image ${DEBUG_IMAGE} pulled?)`);
}

/** revert: stop the sleep, wait for the container to exit (it runs its revert on the way out) */
export async function debugStop(kubeContext: string, ns: string, pod: string, container: string): Promise<void> {
  try {
    await kubectl(kubeContext, '-n', ns, 'exec', pod, '-c', container, '--', ...STOP);
  } catch (e) {
    if (gone(e)) return; // the pod is gone (killed, rescheduled) or the container already exited at its deadline
    throw e;
  }
  const until = Date.now() + 60_000;
  while (Date.now() < until) {
    const p = await kjson(kubeContext, '-n', ns, 'get', 'pod', pod).catch(() => null);
    if (!p) return;
    const s = (p.status.ephemeralContainerStatuses ?? []).find((c: any) => c.name === container);
    if (!s || s.state?.terminated) return;
    await sleep(1000);
  }
  throw new Error(`${ns}/${pod} ${container}: still running 60 s after the revert`);
}
