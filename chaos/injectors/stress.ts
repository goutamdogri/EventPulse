// cpu-stress (I6, I8): busy loops in an ephemeral container of the pod. They compete with the pod for the node's
// CPU (the app containers have no CPU limit, ADR 0029); a CPU *limit* that throttles is a values-override
// (resources.limits.cpu), which experiment I8 uses.
import { debugApply } from './debug.ts';
import { livePods } from './kube.ts';
import { int, type Injector, needTarget, target } from './types.ts';

export function cpuScript(workers: number): { apply: string; revert: string } {
  return {
    apply: `: > /tmp/chaos-pids; for i in $(seq ${workers}); do (while :; do :; done) & echo $! >> /tmp/chaos-pids; done`,
    revert: 'kill $(cat /tmp/chaos-pids) 2>/dev/null; true',
  };
}
export const cpuStress: Injector = {
  name: 'cpu-stress',
  summary: 'N busy loops next to the target pod (node CPU contention)',
  envs: ['local', 'cloud'],
  check: (p) => [...needTarget(p), ...(p.workers !== undefined && !(Number.isInteger(p.workers) && (p.workers as number) >= 1 && (p.workers as number) <= 8) ? ['workers: 1-8'] : [])],
  scope: (p) => ({ namespaces: [target(p)!.ns], pods: int(p, 'count', 1) }),
  async apply(ctx, p, register) {
    const t = target(p)!;
    const victims = (await livePods(ctx.kubeContext, t.ns, t.selector)).slice(0, int(p, 'count', 1));
    if (victims.length === 0) throw new Error(`no running pod matches ${t.ns}/${t.selector}`);
    const workers = int(p, 'workers', 2);
    for (const v of victims) {
      await debugApply(ctx, { ns: t.ns, pod: v.name, container: t.container, profile: 'general', ...cpuScript(workers) }, register);
      ctx.seq++;
    }
    return `${workers} busy loops in ${victims.map((v) => v.name).join(', ')}`;
  },
};
